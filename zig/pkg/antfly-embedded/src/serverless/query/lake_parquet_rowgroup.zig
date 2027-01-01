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

//! RowSource batch assembly for the first supported Parquet scan path.

const std = @import("std");
const record_reader = @import("antfly-json").records;
const cacheAllocator = @import("antfly_platform").allocator.concurrentFallback;
const Allocator = std.mem.Allocator;
const external_binding = @import("../external_source/catalog_binding.zig");
const external_source = @import("../external_source/types.zig");
const algebraic_segment = @import("../algebraic_segment/mod.zig");
const rowsource_bridge = @import("../external_source/rowsource_bridge.zig");
const parquet_footer = @import("lake_parquet_footer.zig");
const parquet_metadata = @import("lake_parquet_metadata.zig");
const parquet_page = @import("lake_parquet_page.zig");
const lake_rows = @import("lake_rows.zig");
const lake_scan_plan = @import("lake_scan_plan.zig");
const lake_sidecar_selection = @import("lake_sidecar_selection.zig");
const range_io = @import("lake_range_io.zig");
const sidecar_manifest = @import("../segment/sidecar_manifest.zig");
const rowsource = @import("../../storage/rowsource/types.zig");
const rowsource_external = @import("../../storage/rowsource/external.zig");
const resource_manager_mod = @import("../../storage/resource_manager.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const snappy = @import("../../encoding/snappy.zig");
pub const ObjectRangeCacheDigest = [std.crypto.hash.sha2.Sha256.digest_length]u8;

pub const MaterializationLimits = struct {
    page_encoding: ?parquet_page.Encoding = null,
    preserve_dictionary: bool = false,
    /// Only immutable decoded-cache pages may borrow a separately pinned dictionary.
    borrow_dictionary: bool = false,
    /// Legacy row scanners retain their approximate numeric contract. Native
    /// SQL and public typed lake rows explicitly select lossless decimal text.
    decimal_representation: enum { approximate_number, exact_string, native_decimal } = .approximate_number,
    /// Internal page cursor: physical rows represented by the supplied page.
    page_row_count: ?usize = null,
    max_rows: usize = 1_000_000,
    max_projected_cells: usize = 8_000_000,
    max_struct_allocation_bytes: usize = 256 * 1024 * 1024,
    max_input_bytes: usize = 256 * 1024 * 1024,
    max_decoded_bytes: usize = 256 * 1024 * 1024,
    max_physical_reads: usize = 4096,

    pub fn validate(self: MaterializationLimits) !void {
        if (self.max_rows == 0 or
            self.max_projected_cells == 0 or
            self.max_struct_allocation_bytes == 0 or
            self.max_input_bytes == 0 or
            self.max_decoded_bytes == 0 or
            self.max_physical_reads == 0)
        {
            return error.InvalidParquetMaterializationLimits;
        }
    }
};

pub const ColumnChunkInput = struct {
    column_id: []const u8,
    /// Raw column chunk bytes for one supported i64 column path.
    bytes: []const u8,
    dictionary: ?*const parquet_page.Dictionary = null,

    pub fn validate(self: ColumnChunkInput) !void {
        if (self.column_id.len == 0) return error.InvalidParquetRowGroupBatch;
        if (self.bytes.len == 0) return error.InvalidParquetRowGroupBatch;
    }
};

pub const RowGroupInput = struct {
    file_id: []const u8,
    row_group_ordinal: u32,
    chunks: []const ColumnChunkInput,

    pub fn validate(self: RowGroupInput) !void {
        if (self.file_id.len == 0) return error.InvalidParquetRowGroupBatch;
        if (self.chunks.len == 0) return error.InvalidParquetRowGroupBatch;
        for (self.chunks) |chunk| try chunk.validate();
    }
};

pub const ObjectRangeReader = struct {
    ctx: *anyopaque,
    read_range_alloc: *const fn (
        ctx: *anyopaque,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        offset: u64,
        len: usize,
    ) anyerror![]u8,
    read_planned_range_alloc: ?*const fn (
        ctx: *anyopaque,
        alloc: Allocator,
        read: range_io.RangeRead,
    ) anyerror![]u8 = null,

    read_planned_range_lease: ?*const fn (*anyopaque, Allocator, range_io.RangeRead) anyerror!range_io.RangeLease = null,
    pub fn readPlannedLease(self: ObjectRangeReader, alloc: Allocator, read: range_io.RangeRead) !range_io.RangeLease {
        try read.validate();
        const lease = if (self.read_planned_range_lease) |read_fn| try read_fn(self.ctx, alloc, read) else range_io.RangeLease{ .bytes = try self.readPlannedAlloc(alloc, read), .owner = .{ .allocation = alloc } };
        errdefer lease.release();
        if (lease.bytes.len != read.range.len) return error.InvalidLakeRangeRead;
        return lease;
    }

    pub fn readAlloc(
        self: ObjectRangeReader,
        alloc: Allocator,
        bucket: []const u8,
        key: []const u8,
        offset: u64,
        len: usize,
    ) ![]u8 {
        if (bucket.len == 0 or key.len == 0 or len == 0) return error.InvalidLakeRangeRead;
        if (len > range_io.max_physical_range_read_bytes) return error.LakeRangeReadTooLarge;
        const bytes = try self.read_range_alloc(self.ctx, alloc, bucket, key, offset, len);
        errdefer alloc.free(bytes);
        if (bytes.len != len) return error.InvalidLakeRangeRead;
        return bytes;
    }

    pub fn readPlannedAlloc(
        self: ObjectRangeReader,
        alloc: Allocator,
        read: range_io.RangeRead,
    ) ![]u8 {
        try read.validate();
        const len: usize = std.math.cast(usize, read.range.len) orelse return error.InvalidLakeRangeRead;
        const bytes = if (self.read_planned_range_alloc) |read_planned|
            try read_planned(self.ctx, alloc, read)
        else
            try self.readAlloc(alloc, read.object.bucket, read.object.key, read.range.offset, len);
        errdefer alloc.free(bytes);
        if (bytes.len != len) return error.InvalidLakeRangeRead;
        return bytes;
    }
};

const object_range_cache_lane_count = @typeInfo(range_io.CacheLane).@"enum".field_names.len;

pub const ObjectRangeCacheLaneStats = struct {
    hits: usize = 0,
    misses: usize = 0,
    stored_bytes: usize = 0,
    evicted_bytes: usize = 0,
    rejected_bytes: usize = 0,
};

pub const ObjectRangeCacheStats = struct {
    hits: usize = 0,
    misses: usize = 0,
    stored_bytes: usize = 0,
    evicted_bytes: usize = 0,
    rejected_bytes: usize = 0,
    lanes: [object_range_cache_lane_count]ObjectRangeCacheLaneStats = @as([object_range_cache_lane_count]ObjectRangeCacheLaneStats, @splat(.{})),

    pub fn lane(self: ObjectRangeCacheStats, cache_lane: range_io.CacheLane) ObjectRangeCacheLaneStats {
        return self.lanes[@backingInt(cache_lane)];
    }
};

pub const ObjectRangeCachePolicy = struct {
    max_total_bytes: ?usize = null,
    max_bytes_by_lane: [object_range_cache_lane_count]?usize = @as([object_range_cache_lane_count]?usize, @splat(null)),
    protected_lanes: [object_range_cache_lane_count]bool = @as([object_range_cache_lane_count]bool, @splat(false)),
    max_fetch_bytes: usize = range_io.max_physical_range_read_bytes,

    pub fn lakeServingDefaults(max_total_bytes: usize) ObjectRangeCachePolicy {
        var policy = ObjectRangeCachePolicy{};
        policy.setTotalLimit(max_total_bytes);
        policy.protectLane(.metadata);
        policy.protectLane(.serving_sidecar);
        policy.setLaneLimit(.broad_scan_scratch, max_total_bytes / 8);
        return policy;
    }

    pub fn withLaneLimit(cache_lane: range_io.CacheLane, max_bytes: usize) ObjectRangeCachePolicy {
        var policy = ObjectRangeCachePolicy{};
        policy.max_bytes_by_lane[@backingInt(cache_lane)] = max_bytes;
        return policy;
    }

    pub fn setLaneLimit(self: *ObjectRangeCachePolicy, cache_lane: range_io.CacheLane, max_bytes: usize) void {
        self.max_bytes_by_lane[@backingInt(cache_lane)] = max_bytes;
    }

    pub fn setTotalLimit(self: *ObjectRangeCachePolicy, max_bytes: usize) void {
        self.max_total_bytes = max_bytes;
    }

    pub fn setFetchLimit(self: *ObjectRangeCachePolicy, max_bytes: usize) void {
        self.max_fetch_bytes = @min(max_bytes, range_io.max_physical_range_read_bytes);
    }

    pub fn protectLane(self: *ObjectRangeCachePolicy, cache_lane: range_io.CacheLane) void {
        self.protected_lanes[@backingInt(cache_lane)] = true;
    }

    pub fn laneLimit(self: ObjectRangeCachePolicy, cache_lane: range_io.CacheLane) ?usize {
        return self.max_bytes_by_lane[@backingInt(cache_lane)];
    }

    pub fn isProtected(self: ObjectRangeCachePolicy, cache_lane: range_io.CacheLane) bool {
        return self.protected_lanes[@backingInt(cache_lane)];
    }
};

pub const ObjectRangeCacheEntry = struct {
    bytes: []u8,
    checksum: ObjectRangeCacheDigest,
};

pub const PersistentObjectRangeCacheDurability = enum {
    /// Cache entries are checksum-protected and disposable. Atomic rename is
    /// sufficient by default, avoiding a storage durability barrier on the
    /// query miss path.
    cache_only,
    /// Opt-in for deployments that prefer surviving a host crash over miss
    /// latency, even though every entry can be fetched again from its source.
    durable,
};

pub const PersistentObjectRangeCachePolicy = struct {
    /// Includes the provenance header as well as payload bytes.
    max_total_bytes: usize = @min(std.math.maxInt(usize), 10 * 1024 * 1024 * 1024),
    max_entries: usize = 16_384,
    /// Pending and in-flight write memory is independently bounded so a slow
    /// local disk cannot turn object-store misses into an unbounded RAM queue.
    max_write_queue_bytes: usize = 512 * 1024 * 1024,
    max_write_queue_entries: usize = 64,
    max_cache_key_bytes: usize = 64 * 1024,
    durability: PersistentObjectRangeCacheDurability = .cache_only,
    /// Reserve up to this much disk for metadata/sidecars, capped at a quarter
    /// of total capacity. Broad scans can use free space but cannot displace
    /// the protected working set; zero disables the reservation.
    protected_bytes: usize = 256 * 1024 * 1024,

    pub fn validate(self: PersistentObjectRangeCachePolicy) !void {
        if (self.max_total_bytes == 0 or self.max_entries == 0 or
            self.max_write_queue_bytes == 0 or self.max_write_queue_entries == 0 or self.max_cache_key_bytes == 0 or
            self.max_cache_key_bytes > std.math.maxInt(u32))
        {
            return error.InvalidPersistentObjectRangeCachePolicy;
        }
    }
};

pub const PersistentObjectRangeCacheStats = struct {
    inventory_checkpoint_hits: usize = 0,
    inventory_scan_entries: usize = 0,
    read_hits: usize = 0,
    read_misses: usize = 0,
    read_errors: usize = 0,
    stored_bytes: usize = 0,
    protected_stored_bytes: usize = 0,
    entries: usize = 0,
    evicted_bytes: usize = 0,
    evicted_entries: usize = 0,
    corrupt_entries_removed: usize = 0,
    temporary_files_removed: usize = 0,
    writes_completed: usize = 0,
    write_errors: usize = 0,
    /// Static error name; safe to expose after the worker/request is gone.
    last_write_error: ?[]const u8 = null,
    writes_coalesced: usize = 0,
    writes_dropped: usize = 0,
    dropped_bytes: usize = 0,
    drops_policy: usize = 0,
    drops_queue: usize = 0,
    drops_memory: usize = 0,
    drops_capacity: usize = 0,
    drops_allocation: usize = 0,
    drops_closing: usize = 0,
    queued_bytes: usize = 0,
    queued_entries: usize = 0,
};

pub const PersistentObjectRangeCacheEnqueueResult = enum {
    enqueued,
    coalesced,
    dropped,
};

const CacheDropReason = enum { policy, queue, memory, capacity, allocation, closing };

pub const PersistentObjectRangeCacheResources = struct {
    /// Called without the disk-cache mutex when eviction is blocked by pins.
    /// Release one idle consumer lease and return true only on progress.
    /// The callback owner must outlive the write worker.
    reclaim_idle: ?struct { ptr: *anyopaque, reclaim_one: *const fn (*anyopaque) bool } = null,
    /// Optional node-wide memory and storage envelope. The manager must
    /// outlive the cache. Queue memory is charged to
    /// `lake_range_cache_queue`; if the manager has a CapacitySource, each
    /// physical cache write also reserves future disk growth before I/O.
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
};

pub const PersistentObjectRangeCache = struct {
    state: *PersistentObjectRangeCacheState,

    /// The owner selects persistence independently of optional I/O resources.
    /// An encrypted owner lends its keyring path until initialization completes.
    pub const Persistence = union(enum) {
        memory_only,
        plaintext,
        encrypted: []const u8,
    };

    pub fn init(io: std.Io, root_dir: []const u8) !PersistentObjectRangeCache {
        if (!@import("builtin").is_test) @compileError("pass the cache owner's persistence to initWithPolicy");
        return try initWithPolicy(io, root_dir, .plaintext, .{});
    }

    pub fn initWithDurability(
        io: std.Io,
        root_dir: []const u8,
        durability: PersistentObjectRangeCacheDurability,
    ) !PersistentObjectRangeCache {
        if (!@import("builtin").is_test) @compileError("pass the cache owner's persistence to initWithPolicy");
        return try initWithPolicy(io, root_dir, .plaintext, .{ .durability = durability });
    }

    /// The returned cache is the sole process owner for `root_dir`. Quiesce
    /// callers, then call `deinit` to drain accepted writes and release the
    /// worker.
    pub fn initWithPolicy(
        io: std.Io,
        root_dir: []const u8,
        persistence: Persistence,
        policy: PersistentObjectRangeCachePolicy,
    ) !PersistentObjectRangeCache {
        return try initWithPolicyAndResources(io, root_dir, persistence, policy, .{});
    }

    pub fn initWithPolicyAndResources(
        io: std.Io,
        root_dir: []const u8,
        persistence: Persistence,
        policy: PersistentObjectRangeCachePolicy,
        resources: PersistentObjectRangeCacheResources,
    ) !PersistentObjectRangeCache {
        const keyring_path: ?[]const u8 = switch (persistence) {
            .memory_only => return error.LakeCacheEncryptionRequired,
            .plaintext => null,
            .encrypted => |path| if (path.len == 0) return error.LakeCacheEncryptionRequired else path,
        };
        try policy.validate();
        if (root_dir.len == 0) return error.InvalidPersistentObjectRangeCachePolicy;

        const internal_alloc = cacheAllocator();
        const state = try internal_alloc.create(PersistentObjectRangeCacheState);
        errdefer internal_alloc.destroy(state);
        // Never admit or overwrite a legacy plaintext inventory on enrollment.
        const owned_root = if (keyring_path != null)
            try std.fs.path.join(internal_alloc, &.{ root_dir, cache_key_mount.directory_name })
        else
            try internal_alloc.dupe(u8, root_dir);
        errdefer internal_alloc.free(owned_root);
        state.* = .{
            .alloc = internal_alloc,
            .root_dir = owned_root,
            .policy = policy,
            .io = io,
            .resource_manager = resources.resource_manager,
            .reclaim_idle = resources.reclaim_idle,
        };
        errdefer if (state.owner_lock) |file| file.close(io);
        errdefer state.wipeKeys();
        try state.initializeInventory(keyring_path);
        errdefer state.deinitInventory();
        // Reads and startup inventory do not need a writer. Admit the
        // optional worker lazily on the first queued write so executor
        // pressure cannot discard an otherwise usable persisted cache.
        return .{ .state = state };
    }

    /// Borrowed for the lifetime of the cache. Eviction never requires
    /// a recovery key, even while the mount retains its wrapping receipt.
    pub fn keyDependency(self: *const PersistentObjectRangeCache) ?CacheDependency.Descriptor {
        const keys = if (self.state.keys) |*keys| keys else return null;
        return keys.dependency.?.value.describe(.cache_envelope);
    }

    pub fn deinit(self: *PersistentObjectRangeCache) void {
        const state = self.state;
        const io = state.io;
        state.mutex.lockUncancelable(io);
        state.closing = true;
        state.condition.broadcast(io);
        state.mutex.unlock(io);
        if (state.worker) |*worker| _ = worker.await(io);
        // Only quiescent, fully drained owners publish a restart hint. The
        // hint is consumed before serving; a crash always falls back to scan.
        state.saveInventoryCheckpoint() catch {};
        state.deinitInventory();
        state.wipeKeys();
        state.pending.deinit(state.alloc);
        state.queue.deinit(state.alloc);
        if (state.owner_lock) |file| file.close(io);
        state.alloc.free(state.root_dir);
        const internal_alloc = state.alloc;
        internal_alloc.destroy(state);
        self.* = undefined;
    }

    pub fn isEncrypted(self: *const PersistentObjectRangeCache) bool {
        return self.state.keys != null;
    }

    pub fn configuredPolicy(self: *const PersistentObjectRangeCache) PersistentObjectRangeCachePolicy {
        return self.state.policy;
    }

    pub fn statsSnapshot(self: *const PersistentObjectRangeCache) PersistentObjectRangeCacheStats {
        const state = self.state;
        const io = state.io;
        state.mutex.lockUncancelable(io);
        defer state.mutex.unlock(io);
        var stats = state.stats;
        stats.queued_bytes = state.pending_bytes;
        stats.queued_entries = state.pending_count;
        return stats;
    }

    pub fn flush(self: *PersistentObjectRangeCache) void {
        const state = self.state;
        const io = state.io;
        state.mutex.lockUncancelable(io);
        defer state.mutex.unlock(io);
        while (state.pending_count != 0) state.condition.waitUncancelable(io, &state.mutex);
    }

    pub fn readAlloc(
        self: *PersistentObjectRangeCache,
        alloc: Allocator,
        cache_key: []const u8,
        expected_len: usize,
    ) !?[]u8 {
        return self.readAllocFor(alloc, cache_key, expected_len, null, .{});
    }

    pub fn readAllocFor(
        self: *PersistentObjectRangeCache,
        alloc: Allocator,
        cache_key: []const u8,
        expected_len: usize,
        expected_digest: ?[32]u8,
        context: @import("lake_read_context.zig").Context,
    ) !?[]u8 {
        if (expected_len > range_io.max_physical_range_read_bytes) return error.InvalidLakeRangeRead;
        const state = self.state;
        if (cache_key.len > state.policy.max_cache_key_bytes) {
            state.recordReadMiss();
            return null;
        }
        const path = try self.cachePathAlloc(alloc, cache_key);
        defer alloc.free(path);
        const filename = std.fs.path.basename(path);
        const entry = state.pinEntry(filename) orelse {
            state.recordReadMiss();
            return null;
        };
        var valid = true;
        defer state.releaseEntry(entry, valid);
        const payload = persistentObjectRangeReadEntryWithIoAlloc(
            state.io,
            alloc,
            path,
            cache_key,
            expected_len,
            if (state.keys) |*keys| keys else null,
        ) catch |err| switch (err) {
            error.OutOfMemory => return err,
            error.FileNotFound, error.InvalidPersistentObjectRangeCache => {
                valid = false;
                state.recordReadMiss();
                return null;
            },
            else => {
                state.recordReadError();
                return null;
            },
        };
        errdefer alloc.free(payload.bytes);
        // The AEAD already authenticates ranges without a provider digest.
        // A supplied content digest remains an independent integrity check.
        if (payload.digest == null and expected_digest == null) {
            try context.ensureActive();
            state.recordReadHit();
            return payload.bytes;
        }
        const actual = try context.sha256(payload.bytes);
        if ((payload.digest != null and !std.crypto.timing_safe.eql([32]u8, payload.digest.?, actual)) or
            (expected_digest != null and !std.mem.eql(u8, &actual, &expected_digest.?)))
        {
            alloc.free(payload.bytes);
            valid = false;
            state.recordReadMiss();
            return null;
        }
        state.recordReadHit();
        return payload.bytes;
    }

    pub fn enqueueWrite(
        self: *PersistentObjectRangeCache,
        cache_key: []const u8,
        bytes: []const u8,
    ) PersistentObjectRangeCacheEnqueueResult {
        return self.state.enqueueWrite(cache_key, bytes);
    }

    /// An authenticated, pinned cache mapping. The cache must outlive every
    /// lease; immutable native snapshots release leases before cache shutdown.
    pub const MappedEntry = struct {
        state: *PersistentObjectRangeCacheState,
        entry: *PersistentObjectRangeCacheEntry,
        mapping: []align(std.heap.page_size_min) u8,
        bytes: []const u8,
        pub fn adviseRandom(self: *const MappedEntry) void {
            self.advise(.random);
        }
        pub fn discardCleanPages(self: *const MappedEntry) void {
            self.advise(.discard);
        }
        fn advise(self: *const MappedEntry, mode: enum { random, discard }) void {
            switch (@import("builtin").os.tag) {
                .linux, .macos => std.posix.madvise(self.mapping.ptr, self.mapping.len, if (mode == .random) std.c.MADV.RANDOM else std.c.MADV.DONTNEED) catch {},
                else => {},
            }
        }
        pub fn deinit(self: *MappedEntry) void {
            if (comptime @import("builtin").os.tag != .freestanding and @import("builtin").os.tag != .wasi and @import("builtin").os.tag != .windows) std.posix.munmap(self.mapping);
            self.state.releaseEntry(self.entry, true);
            self.* = undefined;
        }
    };
    pub fn readMapped(self: *PersistentObjectRangeCache, alloc: Allocator, cache_key: []const u8, expected_len: usize, expected_digest: [32]u8, context: @import("lake_read_context.zig").Context) !?MappedEntry {
        if (self.isEncrypted()) return null;
        if (comptime @import("builtin").os.tag == .freestanding or @import("builtin").os.tag == .wasi or @import("builtin").os.tag == .windows) return null;
        try context.ensureActive();
        if (expected_len > range_io.max_physical_range_read_bytes) return error.InvalidLakeRangeRead;
        const state = self.state;
        if (cache_key.len > state.policy.max_cache_key_bytes) return null;
        const path = try self.cachePathAlloc(alloc, cache_key);
        defer alloc.free(path);
        const entry = state.pinEntry(std.fs.path.basename(path)) orelse return null;
        var retained = false;
        var valid = true;
        defer if (!retained) state.releaseEntry(entry, valid);
        const header_len = std.math.add(usize, persistent_object_range_cache_magic.len + 4 + 32, cache_key.len) catch return error.InvalidLakeRangeRead;
        const exact_len = std.math.add(usize, header_len, expected_len) catch return error.InvalidLakeRangeRead;
        const file = std.Io.Dir.cwd().openFile(state.io, path, .{}) catch {
            valid = false;
            return null;
        };
        defer file.close(state.io);
        if (try file.length(state.io) != exact_len) {
            valid = false;
            return null;
        }
        const mapping = std.posix.mmap(null, exact_len, .{ .READ = true }, .{ .TYPE = .SHARED }, file.handle, 0) catch return null;
        defer if (!retained) std.posix.munmap(mapping);
        const magic_len = persistent_object_range_cache_magic.len;
        const key_end = magic_len + 4 + cache_key.len;
        const payload = mapping[header_len..];
        if (!std.mem.eql(u8, mapping[0..magic_len], persistent_object_range_cache_magic) or std.mem.readInt(u32, mapping[magic_len..][0..4], .little) != cache_key.len or !std.mem.eql(u8, mapping[magic_len + 4 .. key_end], cache_key) or !std.mem.eql(u8, mapping[key_end..header_len], &expected_digest)) {
            valid = false;
            return null;
        }
        const actual = try context.sha256(payload);
        if (!std.mem.eql(u8, &actual, &expected_digest)) {
            valid = false;
            return null;
        }
        try context.ensureActive();
        retained = true;
        state.recordReadHit();
        return .{ .state = state, .entry = entry, .mapping = mapping, .bytes = payload };
    }

    fn cachePathAlloc(self: *const PersistentObjectRangeCache, alloc: Allocator, cache_key: []const u8) ![]u8 {
        const filename = try self.state.filenameAlloc(alloc, cache_key);
        defer alloc.free(filename);
        return try std.fs.path.join(alloc, &.{ self.state.root_dir, filename });
    }
};

const PersistentObjectRangeCacheEntry = struct {
    filename: []u8,
    disk_bytes: usize,
    modified_ns: i128,
    protected: bool = false,
    pin_count: usize = 0,
    removing: bool = false,
    lru_node: std.DoublyLinkedList.Node = .{},
};

const PersistentObjectRangeCacheWrite = struct {
    cache_key: []u8,
    bytes: []u8,
    memory_bytes: usize,
    disk_bytes: usize,
    memory_reservation: ?resource_manager_mod.Reservation,
};

const PersistentObjectRangeCacheWriteOutcome = enum {
    written,
    already_present,
    capacity_unavailable,
};

fn persistentObjectRangeEntryAgeOrder(
    _: void,
    lhs: *PersistentObjectRangeCacheEntry,
    rhs: *PersistentObjectRangeCacheEntry,
) std.math.Order {
    // Inventory retention uses the same ordinary-before-protected preference
    // as live eviction. Keep the discovery heap bounded by the entry ceiling.
    if (lhs.protected != rhs.protected) return if (lhs.protected) .gt else .lt;
    const modified_order = std.math.order(lhs.modified_ns, rhs.modified_ns);
    if (modified_order != .eq) return modified_order;
    if (std.mem.eql(u8, lhs.filename, rhs.filename)) return .eq;
    return if (std.mem.lessThan(u8, lhs.filename, rhs.filename)) .lt else .gt;
}

const cache_key_mount = @import("../../common/lake_cache_key.zig");
const CacheDependency = @import("../../common/secret_record.zig").KeyDependency;
const RangeFrame = @import("antfly_platform").authenticated_stream.DetachedFrame;
const encrypted_range_magic = "AFORCA1\n";
const encrypted_range_overhead = encrypted_range_magic.len + @sizeOf(RangeFrame.Header);

const RangeKeys = struct {
    payload: RangeFrame.Key,
    names: [32]u8,
    inventory: RangeFrame.Key,
    dependency: ?CacheDependency.Registration = null,

    fn mount(a: Allocator, io: std.Io, root: []const u8, path: []const u8, out: *RangeKeys) !void {
        var master: [32]u8 = undefined;
        defer std.crypto.secureZero(u8, &master);
        out.dependency = try cache_key_mount.mount(a, io, root, path, &master);
        const Hmac = std.crypto.auth.hmac.sha2.HmacSha256;
        Hmac.create(&out.payload, "antfly/lake-cache/range/v1", &master);
        Hmac.create(&out.inventory, "antfly/lake-cache/inventory/v1", &master);
        Hmac.create(&out.names, "antfly/lake-cache/filename/v1", &master);
    }
};

const PersistentObjectRangeCacheState = struct {
    keys: ?RangeKeys = null,

    alloc: Allocator,
    root_dir: []u8,
    policy: PersistentObjectRangeCachePolicy,
    io: std.Io,
    resource_manager: ?*resource_manager_mod.ResourceManager = null,
    reclaim_idle: @FieldType(PersistentObjectRangeCacheResources, "reclaim_idle") = null,
    mutex: std.Io.Mutex = .init,
    condition: std.Io.Condition = .init,
    worker: ?std.Io.Future(void) = null,
    closing: bool = false,
    queue: std.ArrayListUnmanaged(PersistentObjectRangeCacheWrite) = .empty,
    queue_head: usize = 0,
    pending: std.StringHashMapUnmanaged(void) = .empty,
    pending_bytes: usize = 0,
    pending_count: usize = 0,
    owner_lock: ?std.Io.File = null,
    entries: std.StringHashMapUnmanaged(*PersistentObjectRangeCacheEntry) = .empty,
    lru: std.DoublyLinkedList = .{},
    stats: PersistentObjectRangeCacheStats = .{},

    fn wipeKeys(self: *@This()) void {
        if (self.keys) |*keys| {
            if (keys.dependency) |*registered| registered.deinit();
            std.crypto.secureZero(u8, std.mem.asBytes(keys));
        }
        self.keys = null;
    }

    fn filenameAlloc(self: *const @This(), a: Allocator, cache_key: []const u8) ![]u8 {
        const keys = if (self.keys) |*keys| keys else return objectRangeCacheKeyDigestHexAlloc(a, cache_key);
        var digest: [32]u8 = undefined;
        std.crypto.auth.hmac.sha2.HmacSha256.create(&digest, cache_key, &keys.names);
        // One public eviction-priority bit lets crash recovery rebuild the
        // inventory without opening every range. It never grants access.
        digest[0] = (digest[0] & 0x7f) | (if (cacheKeyProtected(cache_key)) @as(u8, 0x80) else 0);
        return a.dupe(u8, &std.fmt.bytesToHex(digest, .lower));
    }

    fn initializeInventory(self: *PersistentObjectRangeCacheState, keyring_path: ?[]const u8) !void {
        const io = self.io;
        // Create a private leaf without changing permissions on an existing
        // configured directory (which can belong to other local tooling).
        const leaf = std.mem.trimEnd(u8, self.root_dir, "/\\");
        if (leaf.len == 0) return error.BadPathName;
        try fs_paths.createDirPathPortable(io, std.fs.path.dirname(leaf) orelse ".");
        if (std.fs.path.isAbsolute(leaf)) {
            std.Io.Dir.createDirAbsolute(io, leaf, @fromBackingInt(@intCast(0o700))) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => return err,
            };
        } else {
            std.Io.Dir.cwd().createDir(io, leaf, @fromBackingInt(@intCast(0o700))) catch |err| switch (err) {
                error.PathAlreadyExists => {},
                else => return err,
            };
        }
        var dir = if (std.fs.path.isAbsolute(self.root_dir))
            try std.Io.Dir.openDirAbsolute(io, self.root_dir, .{ .iterate = true })
        else
            try std.Io.Dir.cwd().openDir(io, self.root_dir, .{ .iterate = true });
        defer dir.close(io);
        // Coordinate inventory cleanup/eviction across API owners/processes.
        // Contention disables the optional serving tier instead of blocking a
        // request or mutating another owner's pinned entries.
        self.owner_lock = try dir.createFile(io, cache_key_mount.lock_name, .{
            .truncate = false,
            .lock = .exclusive,
            .lock_nonblocking = true,
            .permissions = @fromBackingInt(@intCast(0o600)),
        });

        if (keyring_path) |path| {
            self.keys = RangeKeys{ .payload = undefined, .names = undefined, .inventory = undefined };
            try RangeKeys.mount(self.alloc, io, self.root_dir, path, &self.keys.?);
        } else if (dir.statFile(io, cache_key_mount.basename, .{ .follow_symlinks = false })) |_| {
            // Reject an enrolled leaf supplied as a plaintext root before
            // restoring, pruning, or publishing any inventory under its lock.
            return error.LakeCacheEncryptionRequired;
        } else |err| {
            if (err != error.FileNotFound) return err;
        }
        if (try self.restoreInventoryCheckpoint(dir)) return;

        var discovered = std.PriorityQueue(
            *PersistentObjectRangeCacheEntry,
            void,
            persistentObjectRangeEntryAgeOrder,
        ).initContext({});
        defer discovered.deinit(self.alloc);
        var registered: usize = 0;
        errdefer {
            for (discovered.items[registered..]) |entry| self.freeEntry(entry);
            self.deinitInventory();
        }

        var iter = dir.iterateAssumeFirstIteration();
        while (try iter.next(io)) |entry| {
            if (entry.kind != .file) continue;
            if (isPersistentObjectRangeTemporaryFilename(entry.name)) {
                dir.deleteFile(io, entry.name) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                };
                self.stats.temporary_files_removed += 1;
                continue;
            }
            if (!isPersistentObjectRangeCacheFilename(entry.name)) continue;
            self.stats.inventory_scan_entries +|= 1;
            const stat = dir.statFile(io, entry.name, .{}) catch |err| switch (err) {
                // Directory iteration and stat are not atomic. A concurrent
                // cleanup may legitimately win this race.
                error.FileNotFound => continue,
                // Do not enable the cache with a managed file that could not
                // be inventoried: it would sit outside the configured disk
                // ceiling and make capacity accounting untrustworthy.
                else => return err,
            };
            const disk_bytes = std.math.cast(usize, stat.size) orelse {
                dir.deleteFile(io, entry.name) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                };
                self.stats.corrupt_entries_removed += 1;
                continue;
            };
            if (disk_bytes == 0 or disk_bytes > self.policy.max_total_bytes) {
                dir.deleteFile(io, entry.name) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => return err,
                };
                if (disk_bytes == 0) {
                    self.stats.corrupt_entries_removed += 1;
                } else {
                    self.stats.evicted_bytes +|= disk_bytes;
                    self.stats.evicted_entries += 1;
                }
                continue;
            }
            const protected = if (self.keys != null) entry.name[0] >= '8' else persistentCachedKeyProtected(io, self.alloc, dir, entry.name, self.policy.max_cache_key_bytes) catch |err| switch (err) {
                error.Canceled => return err,
                else => false,
            };
            const owned = try self.alloc.create(PersistentObjectRangeCacheEntry);
            const filename = self.alloc.dupe(u8, entry.name) catch |err| {
                self.alloc.destroy(owned);
                return err;
            };
            owned.* = .{
                .filename = filename,
                .disk_bytes = disk_bytes,
                .modified_ns = stat.mtime.toNanoseconds(),
                .protected = protected,
            };
            discovered.push(self.alloc, owned) catch |err| {
                self.freeEntry(owned);
                return err;
            };
            if (discovered.count() > self.policy.max_entries) {
                const victim = discovered.pop().?;
                dir.deleteFile(io, victim.filename) catch |err| switch (err) {
                    error.FileNotFound => {},
                    else => {
                        self.freeEntry(victim);
                        return err;
                    },
                };
                self.stats.evicted_bytes +|= victim.disk_bytes;
                self.stats.evicted_entries += 1;
                self.freeEntry(victim);
            }
        }

        std.sort.pdq(*PersistentObjectRangeCacheEntry, discovered.items, {}, struct {
            fn lessThan(_: void, lhs: *PersistentObjectRangeCacheEntry, rhs: *PersistentObjectRangeCacheEntry) bool {
                if (lhs.modified_ns != rhs.modified_ns) return lhs.modified_ns < rhs.modified_ns;
                return std.mem.lessThan(u8, lhs.filename, rhs.filename);
            }
        }.lessThan);
        try self.entries.ensureTotalCapacity(self.alloc, @intCast(discovered.items.len));
        for (discovered.items) |entry| {
            try self.entries.put(self.alloc, entry.filename, entry);
            self.lru.append(&entry.lru_node);
            self.stats.stored_bytes +|= entry.disk_bytes;
            if (entry.protected) self.stats.protected_stored_bytes +|= entry.disk_bytes;
            self.stats.entries +|= 1;
            registered += 1;
        }
        while (self.stats.stored_bytes > self.policy.max_total_bytes or self.stats.entries > self.policy.max_entries) {
            // Recovery may evict protected entries if they alone exceed the
            // new ceiling, but ordinary ranges must be removed first.
            if (!self.evictOne(true)) return error.PersistentObjectRangeCacheRecoveryFailed;
        }
    }

    const InventoryRecord = struct {
        filename: []const u8,
        disk_bytes: usize,
        modified_ns: i128,
        protected: bool,
    };
    const inventory_checkpoint_name = "INVENTORY.clean";
    const inventory_checkpoint_magic = "AFIC2";
    const encrypted_inventory_magic = "AFIA1";
    const inventory_stamp_len = 5 + 8 + 16 + 16;
    const inventory_checkpoint_header = inventory_stamp_len + 32;
    const encrypted_inventory_header = inventory_stamp_len + @sizeOf(RangeFrame.Header);
    const inventory_checkpoint_limit = 8 * 1024 * 1024;

    /// The cache root is private and held under OWNER.lock. An unchanged
    /// directory identity/timestamp plus a clean-shutdown inventory avoids
    /// opening every cached file on restart. This is never byte authority:
    /// readMapped/readAlloc still verify exact keys, lengths and digests.
    fn restoreInventoryCheckpoint(self: *PersistentObjectRangeCacheState, dir: std.Io.Dir) !bool {
        const io = self.io;
        const stamp = try dir.statFile(io, ".", .{});
        const bytes = dir.readFileAlloc(io, inventory_checkpoint_name, self.alloc, .limited(inventory_checkpoint_limit)) catch |err| switch (err) {
            error.FileNotFound => return false,
            error.Canceled => return err,
            else => {
                dir.deleteFile(io, inventory_checkpoint_name) catch {};
                return false;
            },
        };
        defer self.alloc.free(bytes);
        // Consume first. Failure to invalidate prevents the optional fast path
        // from being enabled; after a crash the full scan remains authoritative.
        try dir.deleteFile(io, inventory_checkpoint_name);
        const header_len: usize = if (self.keys != null) encrypted_inventory_header else inventory_checkpoint_header;
        if (bytes.len < header_len or !std.mem.eql(u8, bytes[0..5], if (self.keys != null) encrypted_inventory_magic else inventory_checkpoint_magic)) return false;
        if (std.mem.readInt(u64, bytes[5..13], .little) != @as(u64, @intCast(stamp.inode)) or
            std.mem.readInt(i128, bytes[13..29], .little) != stamp.mtime.toNanoseconds() or
            std.mem.readInt(i128, bytes[29..45], .little) != stamp.ctime.toNanoseconds()) return false;
        const payload = bytes[header_len..];
        if (self.keys) |*keys| {
            RangeFrame.open(&keys.inventory, bytes[0..inventory_stamp_len], bytes[inventory_stamp_len..encrypted_inventory_header].*, payload) catch return false;
        } else {
            var digest: [32]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
            if (!std.mem.eql(u8, &digest, bytes[45..77])) return false;
        }
        const parsed = record_reader.parseFromSlice([]const InventoryRecord, self.alloc, payload, .{}) catch return false;
        defer parsed.deinit();
        if (parsed.value.len > self.policy.max_entries or parsed.value.len > 65_536) return false;
        var total: u64 = 0;
        var protected_total: u64 = 0;
        var names: std.StringHashMapUnmanaged(void) = .empty;
        defer names.deinit(self.alloc);
        for (parsed.value) |record| {
            if (!isPersistentObjectRangeCacheFilename(record.filename) or record.disk_bytes == 0 or record.disk_bytes > self.policy.max_total_bytes or names.contains(record.filename)) return false;
            try names.put(self.alloc, record.filename, {});
            total = std.math.add(u64, total, record.disk_bytes) catch return false;
            if (record.protected) protected_total += record.disk_bytes;
        }
        // A smaller configuration uses normal recovery/eviction, rather than
        // trusting an inventory created under a different capacity envelope.
        if (total > self.policy.max_total_bytes) return false;
        errdefer self.deinitInventory();
        try self.entries.ensureTotalCapacity(self.alloc, @intCast(parsed.value.len));
        for (parsed.value) |record| {
            const entry = try self.alloc.create(PersistentObjectRangeCacheEntry);
            errdefer self.alloc.destroy(entry);
            const filename = try self.alloc.dupe(u8, record.filename);
            entry.* = .{ .filename = filename, .disk_bytes = record.disk_bytes, .modified_ns = record.modified_ns, .protected = record.protected };
            self.entries.putAssumeCapacityNoClobber(filename, entry);
            self.lru.append(&entry.lru_node);
        }
        self.stats.entries = parsed.value.len;
        self.stats.stored_bytes = @intCast(total);
        self.stats.protected_stored_bytes = @intCast(protected_total);
        self.stats.inventory_checkpoint_hits = 1;
        return true;
    }

    fn saveInventoryCheckpoint(self: *PersistentObjectRangeCacheState) !void {
        if (self.entries.count() > 65_536) return;
        const io = self.io;
        var dir = try std.Io.Dir.cwd().openDir(io, self.root_dir, .{});
        defer dir.close(io);
        const records = try self.alloc.alloc(InventoryRecord, self.entries.count());
        defer self.alloc.free(records);
        var node = self.lru.first;
        var count: usize = 0;
        while (node) |current| : (node = current.next) {
            const entry: *PersistentObjectRangeCacheEntry = @alignCast(@fieldParentPtr("lru_node", current));
            if (entry.removing or entry.pin_count != 0) return;
            records[count] = .{ .filename = entry.filename, .disk_bytes = entry.disk_bytes, .modified_ns = entry.modified_ns, .protected = entry.protected };
            count += 1;
        }
        const payload = try std.json.Stringify.valueAlloc(self.alloc, records[0..count], .{});
        defer self.alloc.free(payload);
        const header_len: usize = if (self.keys != null) encrypted_inventory_header else inventory_checkpoint_header;
        if (payload.len > inventory_checkpoint_limit - header_len) return;
        // Creating the file changes directory timestamps. Stamp afterward;
        // writing its contents does not change its parent directory.
        const file = try dir.createFile(io, inventory_checkpoint_name, .{ .truncate = true, .permissions = @fromBackingInt(@intCast(0o600)) });
        defer file.close(io);
        errdefer dir.deleteFile(io, inventory_checkpoint_name) catch {};
        // Directory timestamps can have a coarse clock resolution. Give the
        // sealed directory a deliberately historical mtime so a subsequent
        // entry mutation cannot share this clock tick and validate a stale
        // inventory. Unsupported metadata updates disable only this shortcut.
        try dir.setTimestamps(io, ".", .{ .modify_timestamp = .{ .new = std.Io.Timestamp.fromNanoseconds(1) } });
        const stamp = try dir.statFile(io, ".", .{});
        var header: [encrypted_inventory_header]u8 = undefined;
        header[0..5].* = if (self.keys != null) encrypted_inventory_magic.* else inventory_checkpoint_magic.*;
        std.mem.writeInt(u64, header[5..13], @intCast(stamp.inode), .little);
        std.mem.writeInt(i128, header[13..29], stamp.mtime.toNanoseconds(), .little);
        std.mem.writeInt(i128, header[29..45], stamp.ctime.toNanoseconds(), .little);
        if (self.keys) |*keys| {
            header[inventory_stamp_len..].* = try RangeFrame.seal(io, &keys.inventory, header[0..inventory_stamp_len], payload);
        } else std.crypto.hash.sha2.Sha256.hash(payload, header[45..77], .{});
        try file.writePositionalAll(io, header[0..header_len], 0);
        try file.writePositionalAll(io, payload, header_len);
        if (self.policy.durability == .durable) try file.sync(io);
    }

    fn deinitInventory(self: *PersistentObjectRangeCacheState) void {
        var iter = self.entries.valueIterator();
        while (iter.next()) |entry| self.freeEntry(entry.*);
        self.entries.deinit(self.alloc);
        self.entries = .empty;
        self.lru = .{};
    }

    fn freeEntry(self: *PersistentObjectRangeCacheState, entry: *PersistentObjectRangeCacheEntry) void {
        self.alloc.free(entry.filename);
        self.alloc.destroy(entry);
    }

    fn enqueueWrite(
        self: *PersistentObjectRangeCacheState,
        cache_key: []const u8,
        bytes: []const u8,
    ) PersistentObjectRangeCacheEnqueueResult {
        const disk_bytes = if (self.keys != null)
            std.math.add(usize, encrypted_range_overhead, bytes.len) catch return self.recordDropped(bytes.len, .policy)
        else
            persistentObjectRangeEncodedLen(cache_key.len, bytes.len) orelse
                return self.recordDropped(bytes.len, .policy);
        if (cache_key.len > self.policy.max_cache_key_bytes or disk_bytes > self.policy.max_total_bytes) {
            return self.recordDropped(bytes.len, .policy);
        }
        const memory_bytes = std.math.add(usize, cache_key.len, bytes.len) catch
            return self.recordDropped(bytes.len, .policy);
        var memory_reservation: ?resource_manager_mod.Reservation = if (self.resource_manager) |manager|
            manager.reserve(.lake_range_cache_queue, @intCast(memory_bytes)) catch
                return self.recordDropped(bytes.len, .memory)
        else
            null;

        const owned_key = self.alloc.dupe(u8, cache_key) catch {
            releaseMemoryReservation(&memory_reservation);
            return self.recordDropped(bytes.len, .allocation);
        };

        const io = self.io;
        self.mutex.lockUncancelable(io);
        if (self.closing) {
            _ = self.recordDroppedLocked(bytes.len, .closing);
            self.mutex.unlock(io);
            self.alloc.free(owned_key);
            releaseMemoryReservation(&memory_reservation);
            return .dropped;
        }
        if (self.pending.contains(cache_key)) {
            self.stats.writes_coalesced += 1;
            self.mutex.unlock(io);
            self.alloc.free(owned_key);
            releaseMemoryReservation(&memory_reservation);
            return .coalesced;
        }
        if (self.pending_count >= self.policy.max_write_queue_entries or
            memory_bytes > self.policy.max_write_queue_bytes or
            self.pending_bytes > self.policy.max_write_queue_bytes - memory_bytes)
        {
            _ = self.recordDroppedLocked(bytes.len, .queue);
            self.mutex.unlock(io);
            self.alloc.free(owned_key);
            releaseMemoryReservation(&memory_reservation);
            return .dropped;
        }

        if (self.worker == null) {
            self.worker = io.concurrent(persistentObjectRangeWorkerMain, .{self}) catch {
                _ = self.recordDroppedLocked(bytes.len, .queue);
                self.mutex.unlock(io);
                self.alloc.free(owned_key);
                releaseMemoryReservation(&memory_reservation);
                return .dropped;
            };
        }

        self.pending.put(self.alloc, owned_key, {}) catch {
            _ = self.recordDroppedLocked(bytes.len, .allocation);
            self.mutex.unlock(io);
            self.alloc.free(owned_key);
            releaseMemoryReservation(&memory_reservation);
            return .dropped;
        };
        self.pending_bytes += memory_bytes;
        self.pending_count += 1;
        self.mutex.unlock(io);

        const owned_bytes = self.alloc.dupe(u8, bytes) catch {
            self.rollbackWriteReservation(owned_key, memory_bytes, bytes.len, &memory_reservation);
            return .dropped;
        };

        self.mutex.lockUncancelable(io);
        self.queue.ensureUnusedCapacity(self.alloc, 1) catch {
            _ = self.pending.remove(owned_key);
            decrementSaturating(&self.pending_bytes, memory_bytes);
            decrementSaturating(&self.pending_count, 1);
            _ = self.recordDroppedLocked(bytes.len, .allocation);
            self.condition.broadcast(io);
            self.mutex.unlock(io);
            self.alloc.free(owned_key);
            self.alloc.free(owned_bytes);
            releaseMemoryReservation(&memory_reservation);
            return .dropped;
        };
        self.queue.appendAssumeCapacity(.{
            .cache_key = owned_key,
            .bytes = owned_bytes,
            .memory_bytes = memory_bytes,
            .disk_bytes = disk_bytes,
            .memory_reservation = memory_reservation,
        });
        memory_reservation = null;
        self.condition.signal(io);
        self.mutex.unlock(io);
        return .enqueued;
    }

    fn rollbackWriteReservation(
        self: *PersistentObjectRangeCacheState,
        owned_key: []u8,
        memory_bytes: usize,
        payload_bytes: usize,
        memory_reservation: *?resource_manager_mod.Reservation,
    ) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        _ = self.pending.remove(owned_key);
        decrementSaturating(&self.pending_bytes, memory_bytes);
        decrementSaturating(&self.pending_count, 1);
        _ = self.recordDroppedLocked(payload_bytes, .allocation);
        self.condition.broadcast(io);
        self.mutex.unlock(io);
        self.alloc.free(owned_key);
        releaseMemoryReservation(memory_reservation);
    }

    fn recordDropped(self: *PersistentObjectRangeCacheState, byte_len: usize, reason: CacheDropReason) PersistentObjectRangeCacheEnqueueResult {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.recordDroppedLocked(byte_len, reason);
    }

    fn recordDroppedLocked(self: *PersistentObjectRangeCacheState, byte_len: usize, reason: CacheDropReason) PersistentObjectRangeCacheEnqueueResult {
        self.stats.writes_dropped += 1;
        self.stats.dropped_bytes +|= byte_len;
        switch (reason) {
            inline else => |tag| @field(self.stats, "drops_" ++ @tagName(tag)) +|= 1,
        }
        return .dropped;
    }

    fn recordReadHit(self: *PersistentObjectRangeCacheState) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        self.stats.read_hits += 1;
        self.mutex.unlock(io);
    }

    fn recordReadMiss(self: *PersistentObjectRangeCacheState) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        self.stats.read_misses += 1;
        self.mutex.unlock(io);
    }

    fn recordReadError(self: *PersistentObjectRangeCacheState) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        self.stats.read_misses += 1;
        self.stats.read_errors += 1;
        self.mutex.unlock(io);
    }

    fn pinEntry(self: *PersistentObjectRangeCacheState, filename: []const u8) ?*PersistentObjectRangeCacheEntry {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        const entry = self.entries.get(filename) orelse return null;
        if (entry.removing) return null;
        entry.pin_count += 1;
        self.touchEntryLocked(entry);
        return entry;
    }

    fn releaseEntry(self: *PersistentObjectRangeCacheState, entry: *PersistentObjectRangeCacheEntry, valid: bool) void {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        std.debug.assert(entry.pin_count > 0);
        entry.pin_count -= 1;
        if (!valid) entry.removing = true;
        const should_remove = entry.removing and entry.pin_count == 0 and self.entries.get(entry.filename) == entry;
        self.mutex.unlock(io);
        if (should_remove) self.finishRemovingEntry(entry, true);
    }

    fn touchEntryLocked(self: *PersistentObjectRangeCacheState, entry: *PersistentObjectRangeCacheEntry) void {
        if (self.lru.last == &entry.lru_node) return;
        self.lru.remove(&entry.lru_node);
        self.lru.append(&entry.lru_node);
    }

    fn finishRemovingEntry(
        self: *PersistentObjectRangeCacheState,
        entry: *PersistentObjectRangeCacheEntry,
        corrupt: bool,
    ) void {
        const deleted = self.deleteCacheFile(entry.filename) catch false;
        const io = self.io;
        self.mutex.lockUncancelable(io);
        if (!deleted) {
            entry.removing = false;
            self.condition.broadcast(io);
            self.mutex.unlock(io);
            return;
        }
        if (self.entries.get(entry.filename) != entry or entry.pin_count != 0) {
            self.condition.broadcast(io);
            self.mutex.unlock(io);
            return;
        }
        _ = self.entries.remove(entry.filename);
        self.lru.remove(&entry.lru_node);
        decrementSaturating(&self.stats.stored_bytes, entry.disk_bytes);
        if (entry.protected) decrementSaturating(&self.stats.protected_stored_bytes, entry.disk_bytes);
        decrementSaturating(&self.stats.entries, 1);
        if (corrupt) self.stats.corrupt_entries_removed += 1;
        self.condition.broadcast(io);
        self.mutex.unlock(io);
        self.freeEntry(entry);
    }

    fn evictOne(self: *PersistentObjectRangeCacheState, incoming_protected: bool) bool {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        // Prefer ordinary ranges regardless of insertion order. The reserved
        // pool protects hot footers/indexes against one-off broad scans.
        const reservation = @min(self.policy.protected_bytes, self.policy.max_total_bytes / 4);
        var victim: ?*PersistentObjectRangeCacheEntry = null;
        for (0..2) |pass| {
            var node = self.lru.first;
            while (node) |candidate_node| : (node = candidate_node.next) {
                const candidate: *PersistentObjectRangeCacheEntry = @alignCast(@fieldParentPtr("lru_node", candidate_node));
                if (candidate.pin_count != 0 or candidate.removing) continue;
                if (pass == 0 and candidate.protected) continue;
                if (candidate.protected and !incoming_protected and self.stats.protected_stored_bytes <= reservation) continue;
                victim = candidate;
                break;
            }
            if (victim != null) break;
        }
        const selected = victim orelse {
            self.mutex.unlock(io);
            return false;
        };
        selected.removing = true;
        self.mutex.unlock(io);

        const deleted = self.deleteCacheFile(selected.filename) catch false;
        self.mutex.lockUncancelable(io);
        if (!deleted) {
            selected.removing = false;
            self.mutex.unlock(io);
            return false;
        }
        _ = self.entries.remove(selected.filename);
        self.lru.remove(&selected.lru_node);
        decrementSaturating(&self.stats.stored_bytes, selected.disk_bytes);
        if (selected.protected) decrementSaturating(&self.stats.protected_stored_bytes, selected.disk_bytes);
        decrementSaturating(&self.stats.entries, 1);
        self.stats.evicted_bytes += selected.disk_bytes;
        self.stats.evicted_entries += 1;
        self.mutex.unlock(io);
        self.freeEntry(selected);
        return true;
    }

    fn hasCapacityFor(self: *PersistentObjectRangeCacheState, disk_bytes: usize) bool {
        const io = self.io;
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        return self.stats.entries < self.policy.max_entries and
            self.stats.stored_bytes <= self.policy.max_total_bytes and
            disk_bytes <= self.policy.max_total_bytes - self.stats.stored_bytes;
    }

    fn makeCapacityFor(self: *PersistentObjectRangeCacheState, disk_bytes: usize, protected: bool) bool {
        if (disk_bytes > self.policy.max_total_bytes) return false;
        while (!self.hasCapacityFor(disk_bytes)) {
            if (!self.evictOne(protected)) {
                const reclaim = self.reclaim_idle orelse return false;
                if (!reclaim.reclaim_one(reclaim.ptr)) return false;
            }
        }
        return true;
    }

    fn reserveWriteCapacity(
        self: *PersistentObjectRangeCacheState,
        disk_bytes: usize,
    ) !?resource_manager_mod.CapacityReservation {
        const manager = self.resource_manager orelse return null;
        const source = manager.capacitySource() orelse return null;
        const observation = try source.current();
        // Capacity sources timestamp observations in the native process clock.
        // Io awake has a different origin on Darwin (UPTIME_RAW), so comparing
        // it with CLOCK_MONOTONIC can reject every freshly observed write.
        const now_ns = @import("antfly_platform").time.monotonicNs();
        return manager.reserveCapacity(
            self.alloc,
            source.domain_id,
            @intCast(disk_bytes),
            observation,
            now_ns,
        ) catch |err| switch (err) {
            error.CapacityUnavailable, error.CapacityObservationStale => return error.PersistentObjectRangeCacheCapacityUnavailable,
            else => return err,
        };
    }

    fn writeQueued(self: *PersistentObjectRangeCacheState, task: PersistentObjectRangeCacheWrite) !PersistentObjectRangeCacheWriteOutcome {
        const filename = try self.filenameAlloc(self.alloc, task.cache_key);
        defer self.alloc.free(filename);
        const io = self.io;
        self.mutex.lockUncancelable(io);
        while (self.entries.get(filename)) |entry| {
            if (entry.removing) {
                self.condition.waitUncancelable(io, &self.mutex);
                continue;
            }
            self.touchEntryLocked(entry);
            self.mutex.unlock(io);
            return .already_present;
        }
        self.mutex.unlock(io);
        if (!self.makeCapacityFor(task.disk_bytes, cacheKeyProtected(task.cache_key))) return .capacity_unavailable;
        var capacity_reservation = self.reserveWriteCapacity(task.disk_bytes) catch |err| switch (err) {
            error.PersistentObjectRangeCacheCapacityUnavailable => return .capacity_unavailable,
            else => return err,
        };
        defer if (capacity_reservation) |*reservation| reservation.release();

        const path = try std.fs.path.join(self.alloc, &.{ self.root_dir, filename });
        defer self.alloc.free(path);
        const entry = try self.alloc.create(PersistentObjectRangeCacheEntry);
        errdefer self.alloc.destroy(entry);
        const owned_filename = try self.alloc.dupe(u8, filename);
        errdefer self.alloc.free(owned_filename);
        entry.* = .{
            .filename = owned_filename,
            .disk_bytes = task.disk_bytes,
            .modified_ns = 0,
            .protected = cacheKeyProtected(task.cache_key),
        };
        self.mutex.lockUncancelable(io);
        self.entries.ensureUnusedCapacity(self.alloc, 1) catch |err| {
            self.mutex.unlock(io);
            return err;
        };
        self.mutex.unlock(io);
        if (self.keys) |*keys| {
            // The worker owns this copy. Seal before even opening the temp file.
            const frame = try RangeFrame.seal(io, &keys.payload, task.cache_key, task.bytes);
            try persistentObjectRangeWriteFilePartsAtomicallyWithIo(io, path, &.{ encrypted_range_magic, &frame, task.bytes }, self.policy.durability);
        } else try persistentObjectRangeWriteEntryAtomicallyWithIo(
            io,
            path,
            task.cache_key,
            task.bytes,
            self.policy.durability,
        );

        self.mutex.lockUncancelable(io);
        std.debug.assert(!self.entries.contains(entry.filename));
        self.entries.putAssumeCapacityNoClobber(entry.filename, entry);
        self.lru.append(&entry.lru_node);
        self.stats.stored_bytes +|= entry.disk_bytes;
        if (entry.protected) self.stats.protected_stored_bytes +|= entry.disk_bytes;
        self.stats.entries +|= 1;
        self.mutex.unlock(io);
        return .written;
    }

    fn deleteCacheFile(self: *PersistentObjectRangeCacheState, filename: []const u8) !bool {
        const io = self.io;
        var dir = if (std.fs.path.isAbsolute(self.root_dir))
            try std.Io.Dir.openDirAbsolute(io, self.root_dir, .{})
        else
            try std.Io.Dir.cwd().openDir(io, self.root_dir, .{});
        defer dir.close(io);
        dir.deleteFile(io, filename) catch |err| switch (err) {
            error.FileNotFound => return true,
            else => return err,
        };
        return true;
    }
};

fn persistentObjectRangeWorkerMain(state: *PersistentObjectRangeCacheState) void {
    const io = state.io;
    while (true) {
        state.mutex.lockUncancelable(io);
        while (state.queue_head == state.queue.items.len and !state.closing) {
            state.condition.waitUncancelable(io, &state.mutex);
        }
        if (state.queue_head == state.queue.items.len and state.closing) {
            state.mutex.unlock(io);
            return;
        }
        var task = state.queue.items[state.queue_head];
        state.queue_head += 1;
        if (state.queue_head == state.queue.items.len) {
            state.queue.clearRetainingCapacity();
            state.queue_head = 0;
        }
        state.mutex.unlock(io);

        var write_error: ?[]const u8 = null;
        const outcome = state.writeQueued(task) catch |err| failure: {
            write_error = @errorName(err);
            break :failure null;
        };
        state.mutex.lockUncancelable(io);
        _ = state.pending.remove(task.cache_key);
        decrementSaturating(&state.pending_bytes, task.memory_bytes);
        decrementSaturating(&state.pending_count, 1);
        if (outcome) |result| switch (result) {
            .written, .already_present => state.stats.writes_completed += 1,
            .capacity_unavailable => {
                _ = state.recordDroppedLocked(task.bytes.len, .capacity);
            },
        } else {
            state.stats.write_errors += 1;
            state.stats.last_write_error = write_error;
        }
        state.condition.broadcast(io);
        state.mutex.unlock(io);
        if (state.keys != null) {
            std.crypto.secureZero(u8, task.cache_key);
            if (outcome != .written) std.crypto.secureZero(u8, task.bytes);
        }
        state.alloc.free(task.cache_key);
        state.alloc.free(task.bytes);
        releaseMemoryReservation(&task.memory_reservation);
    }
}

fn releaseMemoryReservation(reservation: *?resource_manager_mod.Reservation) void {
    if (reservation.*) |*held| held.release();
    reservation.* = null;
}

fn persistentObjectRangeEncodedLen(cache_key_len: usize, payload_len: usize) ?usize {
    const fixed_len = persistent_object_range_cache_magic.len + 4 + std.crypto.hash.sha2.Sha256.digest_length;
    const header_len = std.math.add(usize, fixed_len, cache_key_len) catch return null;
    return std.math.add(usize, header_len, payload_len) catch null;
}

fn isPersistentObjectRangeCacheFilename(name: []const u8) bool {
    if (name.len != std.crypto.hash.sha2.Sha256.digest_length * 2) return false;
    for (name) |byte| if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) return false;
    return true;
}

fn isPersistentObjectRangeTemporaryFilename(name: []const u8) bool {
    const digest_len = std.crypto.hash.sha2.Sha256.digest_length * 2;
    return name.len > digest_len and isPersistentObjectRangeCacheFilename(name[0..digest_len]) and
        std.mem.startsWith(u8, name[digest_len..], ".tmp-");
}

pub const ObjectRangeCache = struct {
    entries: std.StringHashMapUnmanaged(ObjectRangeCacheEntry) = .empty,
    stats: ObjectRangeCacheStats = .{},
    policy: ObjectRangeCachePolicy = .{},
    persistent: ?*PersistentObjectRangeCache = null,

    pub fn initWithLakeServingDefaults(max_total_bytes: usize) ObjectRangeCache {
        return .{ .policy = ObjectRangeCachePolicy.lakeServingDefaults(max_total_bytes) };
    }

    pub fn deinit(self: *ObjectRangeCache, alloc: Allocator) void {
        var iter = self.entries.iterator();
        while (iter.next()) |entry| {
            alloc.free(entry.key_ptr.*);
            alloc.free(entry.value_ptr.bytes);
        }
        self.entries.deinit(alloc);
        self.* = undefined;
    }

    pub fn statsSnapshot(self: ObjectRangeCache) ObjectRangeCacheStats {
        return self.stats;
    }

    fn currentBytesForLane(self: ObjectRangeCache, cache_lane: range_io.CacheLane) usize {
        const lane_stats = self.stats.lane(cache_lane);
        return lane_stats.stored_bytes;
    }

    fn ensureLaneCapacity(self: *ObjectRangeCache, alloc: Allocator, cache_lane: range_io.CacheLane, new_bytes: usize) void {
        const limit = self.policy.laneLimit(cache_lane) orelse return;
        if (new_bytes > limit) return;
        while (self.currentBytesForLane(cache_lane) > limit - new_bytes) {
            if (!self.evictOneEntryForLane(alloc, cache_lane)) return;
        }
    }

    fn ensureTotalCapacity(self: *ObjectRangeCache, alloc: Allocator, incoming_lane: range_io.CacheLane, new_bytes: usize) void {
        const limit = self.policy.max_total_bytes orelse return;
        if (new_bytes > limit) return;
        while (self.stats.stored_bytes > limit - new_bytes) {
            if (!self.evictOneEntryForTotal(alloc, incoming_lane)) return;
        }
    }

    fn admitsLaneBytes(self: ObjectRangeCache, cache_lane: range_io.CacheLane, new_bytes: usize) bool {
        const limit = self.policy.laneLimit(cache_lane) orelse return true;
        return self.currentBytesForLane(cache_lane) <= limit and new_bytes <= limit - self.currentBytesForLane(cache_lane);
    }

    fn admitsTotalBytes(self: ObjectRangeCache, new_bytes: usize) bool {
        const limit = self.policy.max_total_bytes orelse return true;
        return self.stats.stored_bytes <= limit and new_bytes <= limit - self.stats.stored_bytes;
    }

    fn evictOneEntryForLane(self: *ObjectRangeCache, alloc: Allocator, cache_lane: range_io.CacheLane) bool {
        var iter = self.entries.iterator();
        while (iter.next()) |entry| {
            const entry_lane = cacheLaneFromObjectRangeCacheKey(entry.key_ptr.*) orelse continue;
            if (entry_lane != cache_lane) continue;
            const key = entry.key_ptr.*;
            const value = entry.value_ptr.*;
            const byte_len = value.bytes.len;
            if (!self.entries.remove(key)) return false;
            alloc.free(key);
            alloc.free(value.bytes);
            decrementSaturating(&self.stats.stored_bytes, byte_len);
            decrementSaturating(&self.stats.lanes[@backingInt(cache_lane)].stored_bytes, byte_len);
            self.stats.evicted_bytes += byte_len;
            self.stats.lanes[@backingInt(cache_lane)].evicted_bytes += byte_len;
            return true;
        }
        return false;
    }

    fn evictOneEntryForTotal(self: *ObjectRangeCache, alloc: Allocator, incoming_lane: range_io.CacheLane) bool {
        var iter = self.entries.iterator();
        while (iter.next()) |entry| {
            const entry_lane = cacheLaneFromObjectRangeCacheKey(entry.key_ptr.*) orelse continue;
            if (!self.canEvictLaneForIncoming(entry_lane, incoming_lane)) continue;
            return self.evictEntry(alloc, entry.key_ptr.*, entry.value_ptr.*, entry_lane);
        }
        return false;
    }

    fn canEvictLaneForIncoming(
        self: ObjectRangeCache,
        entry_lane: range_io.CacheLane,
        incoming_lane: range_io.CacheLane,
    ) bool {
        if (entry_lane == incoming_lane) return true;
        if (self.policy.isProtected(entry_lane) and !self.policy.isProtected(incoming_lane)) return false;
        return true;
    }

    fn evictEntry(
        self: *ObjectRangeCache,
        alloc: Allocator,
        key: []const u8,
        value: ObjectRangeCacheEntry,
        cache_lane: range_io.CacheLane,
    ) bool {
        const byte_len = value.bytes.len;
        if (!self.entries.remove(key)) return false;
        alloc.free(key);
        alloc.free(value.bytes);
        decrementSaturating(&self.stats.stored_bytes, byte_len);
        decrementSaturating(&self.stats.lanes[@backingInt(cache_lane)].stored_bytes, byte_len);
        self.stats.evicted_bytes += byte_len;
        self.stats.lanes[@backingInt(cache_lane)].evicted_bytes += byte_len;
        return true;
    }

    pub fn readAlloc(
        self: *ObjectRangeCache,
        alloc: Allocator,
        reader: ObjectRangeReader,
        read: range_io.RangeRead,
    ) ![]u8 {
        const cache_lane = read.cacheLane();
        const read_len: usize = std.math.cast(usize, read.range.len) orelse {
            return error.InvalidLakeRangeRead;
        };
        if (read_len > self.policy.max_fetch_bytes) return error.LakeRangeReadTooLarge;
        const cache_key = try read.cacheKeyAlloc(alloc);
        defer alloc.free(cache_key);
        if (self.entries.get(cache_key)) |cached| {
            if (cached.bytes.len != read_len) {
                return error.InvalidLakeRangeRead;
            }
            const checksum = objectRangeCacheDigest(cached.bytes);
            if (!std.mem.eql(u8, &cached.checksum, &checksum)) {
                return error.InvalidLakeRangeRead;
            }
            self.stats.hits += 1;
            self.stats.lanes[@backingInt(cache_lane)].hits += 1;
            return try alloc.dupe(u8, cached.bytes);
        }

        if (comptime @import("builtin").os.tag != .freestanding) if (self.persistent) |persistent| {
            if (try persistent.readAlloc(alloc, cache_key, read_len)) |bytes| {
                errdefer alloc.free(bytes);
                self.stats.hits += 1;
                self.stats.lanes[@backingInt(cache_lane)].hits += 1;
                try self.storeFetchedBytes(alloc, cache_key, cache_lane, bytes, false);
                return bytes;
            }
        };

        self.stats.misses += 1;
        self.stats.lanes[@backingInt(cache_lane)].misses += 1;
        const bytes = try readObjectRangeAlloc(alloc, reader, read);
        errdefer alloc.free(bytes);
        try self.storeFetchedBytes(alloc, cache_key, cache_lane, bytes, true);
        return bytes;
    }

    fn storeFetchedBytes(
        self: *ObjectRangeCache,
        alloc: Allocator,
        cache_key: []const u8,
        cache_lane: range_io.CacheLane,
        bytes: []const u8,
        write_persistent: bool,
    ) !void {
        if (comptime @import("builtin").os.tag != .freestanding) if (write_persistent) {
            if (self.persistent) |persistent| {
                _ = persistent.enqueueWrite(cache_key, bytes);
            }
        };
        self.ensureLaneCapacity(alloc, cache_lane, bytes.len);
        self.ensureTotalCapacity(alloc, cache_lane, bytes.len);
        if (!self.admitsLaneBytes(cache_lane, bytes.len) or !self.admitsTotalBytes(bytes.len)) {
            self.stats.rejected_bytes += bytes.len;
            self.stats.lanes[@backingInt(cache_lane)].rejected_bytes += bytes.len;
            return;
        }
        const stored = try alloc.dupe(u8, bytes);
        errdefer alloc.free(stored);
        const entry = ObjectRangeCacheEntry{
            .bytes = stored,
            .checksum = objectRangeCacheDigest(stored),
        };
        const owned_key = try alloc.dupe(u8, cache_key);
        errdefer alloc.free(owned_key);
        try self.entries.put(alloc, owned_key, entry);
        self.stats.stored_bytes += stored.len;
        self.stats.lanes[@backingInt(cache_lane)].stored_bytes += stored.len;
    }
};

const persistent_object_range_cache_magic = "AFORC02\n";
var persistent_object_range_cache_nonce: std.atomic.Value(u64) = .init(0);

fn objectRangeCacheDigest(bytes: []const u8) ObjectRangeCacheDigest {
    var digest: ObjectRangeCacheDigest = undefined;
    std.crypto.hash.sha2.Sha256.hash(bytes, &digest, .{});
    return digest;
}

fn objectRangeCacheKeyDigestHexAlloc(alloc: Allocator, cache_key: []const u8) ![]u8 {
    const digest = objectRangeCacheDigest(cache_key);
    const out = try alloc.alloc(u8, std.crypto.hash.sha2.Sha256.digest_length * 2);
    for (digest, 0..) |byte, idx| {
        out[idx * 2] = hexNibble(byte >> 4);
        out[idx * 2 + 1] = hexNibble(byte & 0x0f);
    }
    return out;
}

fn persistentObjectRangeEncodeAlloc(alloc: Allocator, cache_key: []const u8, bytes: []const u8) ![]u8 {
    const cache_key_len: u32 = std.math.cast(u32, cache_key.len) orelse return error.InvalidLakeRangeRead;
    const digest = objectRangeCacheDigest(bytes);
    const digest_len = std.crypto.hash.sha2.Sha256.digest_length;
    const key_len_field = 4;
    const header_len = std.math.add(
        usize,
        persistent_object_range_cache_magic.len + key_len_field + digest_len,
        cache_key.len,
    ) catch return error.InvalidLakeRangeRead;
    const encoded_len = std.math.add(usize, header_len, bytes.len) catch return error.InvalidLakeRangeRead;
    const encoded = try alloc.alloc(u8, encoded_len);
    var offset: usize = 0;
    @memcpy(encoded[offset..][0..persistent_object_range_cache_magic.len], persistent_object_range_cache_magic);
    offset += persistent_object_range_cache_magic.len;
    std.mem.writeInt(u32, encoded[offset..][0..key_len_field], cache_key_len, .little);
    offset += key_len_field;
    @memcpy(encoded[offset..][0..cache_key.len], cache_key);
    offset += cache_key.len;
    @memcpy(encoded[offset..][0..digest_len], &digest);
    offset += digest_len;
    @memcpy(encoded[offset..], bytes);
    return encoded;
}

fn persistentObjectRangeReadEntryWithIoAlloc(
    io: std.Io,
    alloc: Allocator,
    path: []const u8,
    cache_key: []const u8,
    expected_len: usize,
    keys: ?*const RangeKeys,
) !struct { bytes: []u8, digest: ?[32]u8 } {
    const digest_len = std.crypto.hash.sha2.Sha256.digest_length;
    const key_len_field = 4;
    const fixed_header_len = persistent_object_range_cache_magic.len + key_len_field + digest_len;
    const header_len = if (keys != null) encrypted_range_overhead else std.math.add(usize, fixed_header_len, cache_key.len) catch
        return error.InvalidPersistentObjectRangeCache;
    const exact_len = std.math.add(usize, header_len, expected_len) catch
        return error.InvalidPersistentObjectRangeCache;
    const exact_len_u64 = std.math.cast(u64, exact_len) orelse
        return error.InvalidPersistentObjectRangeCache;

    var file = if (std.fs.path.isAbsolute(path))
        try std.Io.Dir.openFileAbsolute(io, path, .{})
    else
        try std.Io.Dir.cwd().openFile(io, path, .{});
    defer file.close(io);
    if (try file.length(io) != exact_len_u64) return error.InvalidPersistentObjectRangeCache;

    if (keys) |mounted| {
        var header: [encrypted_range_overhead]u8 = undefined;
        if (try file.readPositionalAll(io, &header, 0) != header.len or
            !std.mem.eql(u8, header[0..encrypted_range_magic.len], encrypted_range_magic))
            return error.InvalidPersistentObjectRangeCache;
        const bytes = try alloc.alloc(u8, expected_len);
        errdefer alloc.free(bytes);
        if (try file.readPositionalAll(io, bytes, header.len) != expected_len or try file.length(io) != exact_len_u64)
            return error.InvalidPersistentObjectRangeCache;
        RangeFrame.open(&mounted.payload, cache_key, header[encrypted_range_magic.len..].*, bytes) catch
            return error.InvalidPersistentObjectRangeCache;
        return .{ .bytes = bytes, .digest = null };
    }
    var prefix: [persistent_object_range_cache_magic.len + key_len_field]u8 = undefined;
    if (try file.readPositionalAll(io, &prefix, 0) != prefix.len)
        return error.InvalidPersistentObjectRangeCache;
    if (!std.mem.eql(u8, prefix[0..persistent_object_range_cache_magic.len], persistent_object_range_cache_magic))
        return error.InvalidPersistentObjectRangeCache;
    const stored_cache_key_len = std.mem.readInt(
        u32,
        prefix[persistent_object_range_cache_magic.len..][0..key_len_field],
        .little,
    );
    const expected_cache_key_len = std.math.cast(u32, cache_key.len) orelse
        return error.InvalidPersistentObjectRangeCache;
    if (stored_cache_key_len != expected_cache_key_len)
        return error.InvalidPersistentObjectRangeCache;

    var offset: u64 = prefix.len;
    var key_offset: usize = 0;
    var compare_buffer: [4096]u8 = undefined;
    while (key_offset < cache_key.len) {
        const chunk_len = @min(compare_buffer.len, cache_key.len - key_offset);
        if (try file.readPositionalAll(io, compare_buffer[0..chunk_len], offset) != chunk_len)
            return error.InvalidPersistentObjectRangeCache;
        if (!std.mem.eql(u8, compare_buffer[0..chunk_len], cache_key[key_offset..][0..chunk_len]))
            return error.InvalidPersistentObjectRangeCache;
        key_offset += chunk_len;
        offset += @intCast(chunk_len);
    }

    var expected_checksum: [digest_len]u8 = undefined;
    if (try file.readPositionalAll(io, &expected_checksum, offset) != digest_len)
        return error.InvalidPersistentObjectRangeCache;
    offset += digest_len;

    const payload = try alloc.alloc(u8, expected_len);
    errdefer alloc.free(payload);
    if (try file.readPositionalAll(io, payload, offset) != expected_len)
        return error.InvalidPersistentObjectRangeCache;
    var extra: [1]u8 = undefined;
    if (try file.readPositionalAll(io, &extra, exact_len_u64) != 0)
        return error.InvalidPersistentObjectRangeCache;
    if (try file.length(io) != exact_len_u64) return error.InvalidPersistentObjectRangeCache;
    return .{ .bytes = payload, .digest = expected_checksum };
}

fn persistentObjectRangeEnsureParentDir(io: std.Io, path: []const u8) !void {
    const parent = std.fs.path.dirname(path) orelse return;
    try fs_paths.createDirPathPortable(io, parent);
}

fn persistentObjectRangeWriteFileAtomically(
    io: std.Io,
    path: []const u8,
    contents: []const u8,
    durability: PersistentObjectRangeCacheDurability,
) !void {
    return persistentObjectRangeWriteFilePartsAtomicallyWithIo(io, path, &.{contents}, durability);
}

fn persistentObjectRangeWriteEntryAtomically(
    io: std.Io,
    path: []const u8,
    cache_key: []const u8,
    bytes: []const u8,
    durability: PersistentObjectRangeCacheDurability,
) !void {
    return try persistentObjectRangeWriteEntryAtomicallyWithIo(io, path, cache_key, bytes, durability);
}

fn persistentObjectRangeWriteEntryAtomicallyWithIo(
    io: std.Io,
    path: []const u8,
    cache_key: []const u8,
    bytes: []const u8,
    durability: PersistentObjectRangeCacheDurability,
) !void {
    const cache_key_len: u32 = std.math.cast(u32, cache_key.len) orelse return error.InvalidLakeRangeRead;
    var cache_key_len_bytes: [4]u8 = undefined;
    std.mem.writeInt(u32, &cache_key_len_bytes, cache_key_len, .little);
    const digest = objectRangeCacheDigest(bytes);
    try persistentObjectRangeWriteFilePartsAtomicallyWithIo(io, path, &.{
        persistent_object_range_cache_magic,
        &cache_key_len_bytes,
        cache_key,
        &digest,
        bytes,
    }, durability);
}

fn persistentObjectRangeWriteFilePartsAtomicallyWithIo(
    io: std.Io,
    path: []const u8,
    parts: []const []const u8,
    durability: PersistentObjectRangeCacheDurability,
) !void {
    var entropy: [8]u8 = undefined;
    try io.randomSecure(&entropy);
    const random_suffix = std.fmt.bytesToHex(entropy, .lower);
    const tmp_path = try std.fmt.allocPrint(std.heap.page_allocator, "{s}.tmp-{d}-{s}", .{
        path,
        persistent_object_range_cache_nonce.fetchAdd(1, .monotonic),
        &random_suffix,
    });
    defer std.heap.page_allocator.free(tmp_path);
    errdefer if (std.fs.path.isAbsolute(tmp_path))
        std.Io.Dir.deleteFileAbsolute(io, tmp_path) catch {}
    else
        std.Io.Dir.cwd().deleteFile(io, tmp_path) catch {};
    {
        var file = if (std.fs.path.isAbsolute(tmp_path))
            try std.Io.Dir.createFileAbsolute(io, tmp_path, .{ .truncate = true, .exclusive = true, .permissions = @fromBackingInt(@intCast(0o600)) })
        else
            try std.Io.Dir.cwd().createFile(io, tmp_path, .{ .truncate = true, .exclusive = true, .permissions = @fromBackingInt(@intCast(0o600)) });
        defer file.close(io);
        var buf: [4096]u8 = undefined;
        var writer = file.writer(io, &buf);
        for (parts) |part| try writer.interface.writeAll(part);
        try writer.end();
        if (durability == .durable) try file.sync(io);
    }
    if (std.fs.path.isAbsolute(path)) {
        try std.Io.Dir.renameAbsolute(tmp_path, path, io);
    } else {
        try std.Io.Dir.rename(std.Io.Dir.cwd(), tmp_path, std.Io.Dir.cwd(), path, io);
    }
    if (durability == .durable) {
        if (std.fs.path.dirname(path)) |parent| try fs_paths.syncDirPortable(io, parent);
    }
}

fn hexNibble(value: u8) u8 {
    return if (value < 10) '0' + value else 'a' + (value - 10);
}

fn decrementSaturating(value: *usize, amount: usize) void {
    value.* = if (value.* >= amount) value.* - amount else 0;
}

pub fn cacheLaneFromObjectRangeCacheKey(cache_key: []const u8) ?range_io.CacheLane {
    const marker = ":purpose=";
    const marker_index = std.mem.indexOf(u8, cache_key, marker) orelse return null;
    const purpose_start = marker_index + marker.len;
    const purpose_end = std.mem.indexOfScalarPos(u8, cache_key, purpose_start, ':') orelse cache_key.len;
    const purpose_name = cache_key[purpose_start..purpose_end];
    const purpose = std.meta.stringToEnum(range_io.RangePurpose, purpose_name) orelse return null;
    return purpose.cacheLane();
}

pub const ObjectRangeRowGroupInput = struct {
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,

    pub fn validate(self: ObjectRangeRowGroupInput) !void {
        if (self.file_id.len == 0) return error.InvalidParquetRowGroupBatch;
        if (self.projected_columns.len == 0) return error.InvalidParquetRowGroupBatch;
        for (self.projected_columns) |column| {
            if (column.len == 0) return error.InvalidParquetRowGroupBatch;
        }
    }
};

pub const ObjectRangeRowGroupPlan = struct {
    row_groups: []ObjectRangeRowGroupInput,

    pub fn deinit(self: *ObjectRangeRowGroupPlan, alloc: Allocator) void {
        alloc.free(self.row_groups);
        self.* = undefined;
    }
};

pub const DiscoveredObjectRangeRowGroupPlan = struct {
    inventory: external_source.Inventory,
    row_group_plan: ObjectRangeRowGroupPlan,

    pub fn deinit(self: *DiscoveredObjectRangeRowGroupPlan, alloc: Allocator) void {
        self.row_group_plan.deinit(alloc);
        self.inventory.deinit(alloc);
        self.* = undefined;
    }
};

pub const ObjectRangeRowsQueryRequest = struct {
    binding: ?external_binding.Binding = null,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache = null,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    predicate: ?lake_rows.Predicate = null,
    limit: ?usize = null,
    deleted_row_refs: []const rowsource.RowRef = &.{},
    scan_limits: lake_rows.ScanLimits = .{},
    materialization_limits: MaterializationLimits = .{},
    coalesce_options: range_io.CoalesceOptions = .{},
    sidecars: []const sidecar_manifest.DeclaredArtifact = &.{},
    desired_sidecars: []const lake_sidecar_selection.DesiredSidecar = &.{},
    sidecar_policy: lake_sidecar_selection.Policy = .{},
    candidates: []const lake_rows.SidecarCandidateSet = &.{},
};

pub const ObjectRangeExpressionAggregateRequest = struct {
    binding: ?external_binding.Binding = null,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache = null,
    inventory: external_source.Inventory,
    aggregate: lake_rows.ExpressionAggregateRequest,
    materialization_limits: MaterializationLimits = .{},
    coalesce_options: range_io.CoalesceOptions = .{},
};

pub const OwnedBatch = struct {
    batch: rowsource.ColumnBatch,
    row_refs: []rowsource.RowRef,
    columns: []rowsource.ColumnVector,
    column_names: [][]u8,
    decoded_columns: []DecodedColumn,
    null_bitmaps: [][]u8,

    pub fn deinit(self: *OwnedBatch, alloc: Allocator) void {
        var columns: OwnedColumns = .{ .row_count = self.row_refs.len, .columns = self.columns, .column_names = self.column_names, .decoded_columns = self.decoded_columns, .null_bitmaps = self.null_bitmaps };
        columns.deinit(alloc);
        alloc.free(self.row_refs);
        self.* = undefined;
    }
};

/// Decoded columns retain no row identities. Page cursors create identities
/// once, after aligning columns, for their bounded output batches.
pub const OwnedColumns = struct {
    row_count: usize,
    columns: []rowsource.ColumnVector,
    column_names: [][]u8,
    decoded_columns: []DecodedColumn,
    null_bitmaps: [][]u8,

    pub fn deinit(self: *OwnedColumns, alloc: Allocator) void {
        for (self.column_names) |name| alloc.free(name);
        alloc.free(self.column_names);
        for (self.decoded_columns) |*column| column.deinit(alloc);
        alloc.free(self.decoded_columns);
        for (self.null_bitmaps) |nulls| {
            if (nulls.len > 0) alloc.free(nulls);
        }
        alloc.free(self.null_bitmaps);
        alloc.free(self.columns);
        self.* = undefined;
    }
};

const DecodedColumn = union(enum) {
    decimal128: rowsource.Decimal128,
    i64: []i64,
    f64: []f64,
    bool: []bool,
    bytes: [][]u8,
    packed_bytes: parquet_page.PackedByteArrays,
    dictionary_bytes: rowsource.DictionaryBytes,
    borrowed_dictionary_bytes: rowsource.DictionaryBytes,
    dictionary_i64: rowsource.DictionaryNumeric(i64),
    dictionary_f64: rowsource.DictionaryNumeric(f64),

    pub fn deinit(self: *DecodedColumn, alloc: Allocator) void {
        switch (self.*) {
            .decimal128 => |values| alloc.free(values.values),
            .i64 => |values| alloc.free(values),
            .f64 => |values| alloc.free(values),
            .bool => |values| alloc.free(values),
            .bytes => |values| parquet_page.freePlainByteArrays(alloc, values),
            .packed_bytes => |*values| values.deinit(alloc),
            .dictionary_bytes => |values| values.deinit(alloc),
            .borrowed_dictionary_bytes => |values| alloc.free(values.indices),
            inline .dictionary_i64, .dictionary_f64 => |values| values.deinit(alloc),
        }
        self.* = undefined;
    }
};

fn numericDictionaryColumn(comptime T: type, alloc: Allocator, input: ColumnChunkInput, compression: parquet_page.CompressionCodec, optional: bool, borrow: bool) !struct { column: DecodedColumn, nulls: []u8 } {
    const dictionary = (try parquet_page.Dictionary.values(if (T == i64) .i64 else .f64, input.dictionary)).?;
    const parsed = try parquet_page.parsePageHeader(input.bytes);
    const payload = try parquet_page.decodePagePayloadAlloc(alloc, parsed.header, compression, input.bytes[parsed.header_len..]);
    defer payload.deinit(alloc);
    const decoded = try parquet_page.decodeDictionaryIndices(alloc, parsed.header, dictionary.len, payload.bytes, optional);
    errdefer alloc.free(decoded.indices);
    errdefer if (decoded.nulls.len != 0) alloc.free(decoded.nulls);
    const values = if (borrow) dictionary else try alloc.dupe(T, dictionary);
    const result: rowsource.DictionaryNumeric(T) = .{ .values = values, .indices = decoded.indices, .owned = !borrow };
    return .{ .column = if (T == i64) .{ .dictionary_i64 = result } else .{ .dictionary_f64 = result }, .nulls = decoded.nulls };
}

pub const RowGroupSource = struct {
    inventory: external_source.Inventory,
    row_groups: []const RowGroupInput,
    materialization_limits: MaterializationLimits = .{},
    next_index: usize = 0,
    current: ?OwnedBatch = null,

    pub fn init(inventory: external_source.Inventory, row_groups: []const RowGroupInput) !RowGroupSource {
        try inventory.validate();
        if (inventory.format != .parquet and inventory.format != .iceberg) return error.InvalidParquetRowGroupBatch;
        if (row_groups.len == 0) return error.InvalidParquetRowGroupBatch;
        for (row_groups) |row_group| try row_group.validate();
        return .{
            .inventory = inventory,
            .row_groups = row_groups,
        };
    }

    pub fn deinit(self: *RowGroupSource, alloc: Allocator) void {
        self.clearCurrent(alloc);
        self.* = undefined;
    }

    pub fn rowSource(self: *RowGroupSource) rowsource.Source {
        return .{
            .kind = .external_parquet,
            .ctx = self,
            .next_batch = nextBatch,
            .deinit_fn = deinitSource,
        };
    }

    fn nextBatch(ctx: *anyopaque, alloc: Allocator) !?rowsource.ColumnBatch {
        const self: *RowGroupSource = @ptrCast(@alignCast(ctx));
        self.clearCurrent(alloc);
        if (self.next_index >= self.row_groups.len) return null;

        const input = self.row_groups[self.next_index];
        self.next_index += 1;
        self.current = try buildSupportedI64RowGroupBatchAllocWithLimits(
            alloc,
            self.inventory,
            input.file_id,
            input.row_group_ordinal,
            input.chunks,
            self.materialization_limits,
        );
        return self.current.?.batch;
    }

    fn deinitSource(ctx: *anyopaque, alloc: Allocator) void {
        const self: *RowGroupSource = @ptrCast(@alignCast(ctx));
        self.clearCurrent(alloc);
    }

    fn clearCurrent(self: *RowGroupSource, alloc: Allocator) void {
        if (self.current) |*current| {
            current.deinit(alloc);
            self.current = null;
        }
    }
};

pub const ObjectRangeRowGroupSource = struct {
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache = null,
    inventory: external_source.Inventory,
    row_groups: []const ObjectRangeRowGroupInput,
    coalesce_options: range_io.CoalesceOptions = .{},
    materialization_limits: MaterializationLimits = .{},
    next_index: usize = 0,
    current: ?OwnedBatch = null,

    pub fn init(
        reader: ObjectRangeReader,
        inventory: external_source.Inventory,
        row_groups: []const ObjectRangeRowGroupInput,
    ) !ObjectRangeRowGroupSource {
        try inventory.validate();
        if (inventory.format != .parquet and inventory.format != .iceberg) return error.InvalidParquetRowGroupBatch;
        if (row_groups.len == 0) return error.InvalidParquetRowGroupBatch;
        for (row_groups) |row_group| try row_group.validate();
        return .{
            .reader = reader,
            .inventory = inventory,
            .row_groups = row_groups,
        };
    }

    pub fn initWithCoalesceOptions(
        reader: ObjectRangeReader,
        inventory: external_source.Inventory,
        row_groups: []const ObjectRangeRowGroupInput,
        coalesce_options: range_io.CoalesceOptions,
    ) !ObjectRangeRowGroupSource {
        var source = try init(reader, inventory, row_groups);
        source.coalesce_options = coalesce_options;
        return source;
    }

    pub fn initWithCacheAndCoalesceOptions(
        reader: ObjectRangeReader,
        cache: *ObjectRangeCache,
        inventory: external_source.Inventory,
        row_groups: []const ObjectRangeRowGroupInput,
        coalesce_options: range_io.CoalesceOptions,
    ) !ObjectRangeRowGroupSource {
        var source = try initWithCoalesceOptions(reader, inventory, row_groups, coalesce_options);
        source.cache = cache;
        return source;
    }

    pub fn deinit(self: *ObjectRangeRowGroupSource, alloc: Allocator) void {
        self.clearCurrent(alloc);
        self.* = undefined;
    }

    pub fn rowSource(self: *ObjectRangeRowGroupSource) rowsource.Source {
        return .{
            .kind = sourceKindForInventoryFormat(self.inventory.format),
            .ctx = self,
            .next_batch = nextBatch,
            .deinit_fn = deinitSource,
        };
    }

    fn nextBatch(ctx: *anyopaque, alloc: Allocator) !?rowsource.ColumnBatch {
        const self: *ObjectRangeRowGroupSource = @ptrCast(@alignCast(ctx));
        self.clearCurrent(alloc);
        if (self.next_index >= self.row_groups.len) return null;

        const input = self.row_groups[self.next_index];
        self.next_index += 1;
        self.current = try buildSupportedI64RowGroupBatchFromMaybeCachedCoalescedObjectRangeReaderAlloc(
            alloc,
            self.reader,
            self.cache,
            self.inventory,
            input.file_id,
            input.row_group_ordinal,
            input.projected_columns,
            self.coalesce_options,
            self.materialization_limits,
        );
        return self.current.?.batch;
    }

    fn deinitSource(ctx: *anyopaque, alloc: Allocator) void {
        const self: *ObjectRangeRowGroupSource = @ptrCast(@alignCast(ctx));
        self.clearCurrent(alloc);
    }

    fn clearCurrent(self: *ObjectRangeRowGroupSource, alloc: Allocator) void {
        if (self.current) |*current| {
            current.deinit(alloc);
            self.current = null;
        }
    }
};

pub fn buildRequiredPlainI64RowGroupBatchAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .{ .fixed = .required }, .{});
}

pub fn buildOptionalPlainI64RowGroupBatchAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .{ .fixed = .optional }, .{});
}

pub fn buildDictionaryPlainI64RowGroupBatchAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .{ .fixed = .dictionary_required }, .{});
}

pub fn buildSupportedI64RowGroupBatchAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
) !OwnedBatch {
    return try buildSupportedI64RowGroupBatchAllocWithLimits(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .{});
}

pub fn buildSupportedI64RowGroupBatchAllocWithLimits(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
    limits: MaterializationLimits,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .from_inventory, limits);
}

const PlainI64Mode = enum {
    required,
    optional,
    dictionary_required,
    dictionary_optional,
    int96_timestamp_required,
    int96_timestamp_optional,
    timestamp_millis_required,
    timestamp_millis_optional,
    timestamp_millis_dictionary_required,
    timestamp_millis_dictionary_optional,
    timestamp_micros_required,
    timestamp_micros_optional,
    timestamp_micros_dictionary_required,
    timestamp_micros_dictionary_optional,
    timestamp_nanos_required,
    timestamp_nanos_optional,
    timestamp_nanos_dictionary_required,
    timestamp_nanos_dictionary_optional,
};

const SupportedColumnMode = union(enum) {
    i64: PlainI64Mode,
    i32: PlainI32Mode,
    f64: PlainF64Mode,
    decimal: DecimalMode,
    bool: PlainBoolMode,
    bytes: ByteArrayMode,
};

const PlainI32Mode = enum {
    required,
    optional,
    dictionary_required,
    dictionary_optional,
};

const ByteArrayMode = enum {
    required,
    optional,
    dictionary_required,
    dictionary_optional,
};

const PlainF64Mode = enum {
    required,
    optional,
    dictionary_required,
    dictionary_optional,
    float_required,
    float_optional,
    float_dictionary_required,
    float_dictionary_optional,
};

const DecimalPhysical = enum {
    int32,
    int64,
    byte_array,
    fixed_len_byte_array,
};

const DecimalMode = struct {
    physical: DecimalPhysical,
    nullable: bool = false,
    dictionary: bool = false,
    scale: i32 = 0,
    precision: i32 = 0,
    type_length: usize = 0,
};

const PlainBoolMode = enum {
    required,
    optional,
};

const PlainI64ModeRequest = union(enum) {
    fixed: PlainI64Mode,
    from_inventory,
};

pub fn admitColumnMaterialization(raw_row_count: u64, projected_column_count: usize, limits: MaterializationLimits) !usize {
    return admitMaterializationInternal(raw_row_count, projected_column_count, limits, false);
}

pub fn admitMaterialization(
    raw_row_count: u64,
    projected_column_count: usize,
    limits: MaterializationLimits,
) !usize {
    return admitMaterializationInternal(raw_row_count, projected_column_count, limits, true);
}

fn admitMaterializationInternal(raw_row_count: u64, projected_column_count: usize, limits: MaterializationLimits, include_row_refs: bool) !usize {
    try limits.validate();
    if (projected_column_count == 0) return error.InvalidParquetRowGroupBatch;
    const row_count = std.math.cast(usize, raw_row_count) orelse return error.ParquetRowGroupTooLarge;
    if (row_count > limits.max_rows) return error.ParquetRowGroupTooLarge;
    const projected_cells = std.math.mul(usize, row_count, projected_column_count) catch
        return error.ParquetRowGroupTooLarge;
    if (projected_cells > limits.max_projected_cells) return error.ParquetRowGroupTooLarge;

    var estimated_bytes = std.math.mul(usize, row_count, if (include_row_refs) @sizeOf(rowsource.RowRef) else 0) catch
        return error.ParquetRowGroupTooLarge;
    const column_metadata_bytes = std.math.mul(
        usize,
        projected_column_count,
        @sizeOf(rowsource.ColumnVector) + @sizeOf([]u8) + @sizeOf(DecodedColumn) + @sizeOf([]u8),
    ) catch return error.ParquetRowGroupTooLarge;
    estimated_bytes = std.math.add(usize, estimated_bytes, column_metadata_bytes) catch
        return error.ParquetRowGroupTooLarge;
    const projected_value_bytes = std.math.mul(
        usize,
        projected_cells,
        @max(@sizeOf(i64), @sizeOf([]u8)) + @sizeOf(u8),
    ) catch return error.ParquetRowGroupTooLarge;
    estimated_bytes = std.math.add(usize, estimated_bytes, projected_value_bytes) catch
        return error.ParquetRowGroupTooLarge;
    if (estimated_bytes > limits.max_struct_allocation_bytes) return error.ParquetRowGroupTooLarge;
    return row_count;
}

fn preflightColumnChunks(
    projected_chunks: []const ColumnChunkInput,
    expected_row_count: usize,
    limits: MaterializationLimits,
) !void {
    var input_bytes: usize = 0;
    var decoded_bytes: usize = 0;
    for (projected_chunks) |input| {
        try input.validate();
        input_bytes = std.math.add(usize, input_bytes, input.bytes.len) catch
            return error.ParquetRowGroupTooLarge;
        if (input_bytes > limits.max_input_bytes) return error.ParquetRowGroupTooLarge;
        const usage = try parquet_page.inspectColumnChunkResourceUsage(input.bytes);
        if (usage.data_value_count != expected_row_count) return error.ParquetRowGroupRowCountMismatch;
        decoded_bytes = std.math.add(usize, decoded_bytes, usage.uncompressed_bytes) catch
            return error.ParquetRowGroupTooLarge;
        if (decoded_bytes > limits.max_decoded_bytes) return error.ParquetRowGroupTooLarge;
    }
}

fn admitPhysicalReads(
    physical_reads: []const range_io.RangeRead,
    limits: MaterializationLimits,
) !void {
    if (physical_reads.len > limits.max_physical_reads) return error.ParquetRowGroupTooLarge;
    var total_bytes: usize = 0;
    for (physical_reads) |read| {
        const len = std.math.cast(usize, read.range.len) orelse return error.ParquetRowGroupTooLarge;
        total_bytes = std.math.add(usize, total_bytes, len) catch return error.ParquetRowGroupTooLarge;
        if (total_bytes > limits.max_input_bytes) return error.ParquetRowGroupTooLarge;
    }
}

fn buildPlainI64RowGroupBatchAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
    mode_request: PlainI64ModeRequest,
    limits: MaterializationLimits,
) !OwnedBatch {
    try inventory.validate();
    if (projected_chunks.len == 0) return error.InvalidParquetRowGroupBatch;
    const file = inventory.fileById(file_id) orelse return error.ExternalSourceFileNotFound;
    if (row_group_ordinal >= file.row_groups.len) return error.ExternalSourceRowOutOfBounds;
    _ = try admitMaterialization(limits.page_row_count orelse file.row_groups[row_group_ordinal].row_count, projected_chunks.len, limits);
    var decoded = try buildPlainColumnsAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, mode_request, limits);
    errdefer decoded.deinit(alloc);
    const row_refs = try alloc.alloc(rowsource.RowRef, decoded.row_count);
    errdefer alloc.free(row_refs);
    const binding = rowsource_bridge.bindingFromValidatedInventory(inventory);
    for (row_refs, 0..) |*row_ref, idx| row_ref.* = try rowsource_external.makeRowRef(binding, file_id, row_group_ordinal, idx);
    const batch = rowsource.ColumnBatch{ .snapshot = binding.snapshot(), .row_refs = row_refs, .columns = decoded.columns };
    try rowsource_bridge.validateBatchAgainstInventoryAlloc(alloc, inventory, batch);
    return .{ .batch = batch, .row_refs = row_refs, .columns = decoded.columns, .column_names = decoded.column_names, .decoded_columns = decoded.decoded_columns, .null_bitmaps = decoded.null_bitmaps };
}

/// Column-only decoding preserves the same physical interpretation and limits;
/// an aligned cursor supplies row identities for its output instead of retaining
/// one complete row-reference array for every physical column page.
pub fn buildSupportedColumnsAllocWithLimits(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
    limits: MaterializationLimits,
) !OwnedColumns {
    return buildPlainColumnsAlloc(alloc, inventory, file_id, row_group_ordinal, projected_chunks, .from_inventory, limits);
}

fn buildPlainColumnsAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_chunks: []const ColumnChunkInput,
    mode_request: PlainI64ModeRequest,
    limits: MaterializationLimits,
) !OwnedColumns {
    try inventory.validate();
    if (projected_chunks.len == 0) return error.InvalidParquetRowGroupBatch;
    const file = inventory.fileById(file_id) orelse return error.ExternalSourceFileNotFound;
    if (row_group_ordinal >= file.row_groups.len) return error.ExternalSourceRowOutOfBounds;
    const row_group = file.row_groups[row_group_ordinal];
    if (limits.page_row_count) |count| if (count > row_group.row_count) return error.ExternalSourceRowOutOfBounds;
    const row_count = try admitColumnMaterialization(limits.page_row_count orelse row_group.row_count, projected_chunks.len, limits);
    try preflightColumnChunks(projected_chunks, row_count, limits);
    const columns = try alloc.alloc(rowsource.ColumnVector, projected_chunks.len);
    errdefer alloc.free(columns);
    const column_names = try alloc.alloc([]u8, projected_chunks.len);
    errdefer alloc.free(column_names);
    const decoded_columns = try alloc.alloc(DecodedColumn, projected_chunks.len);
    errdefer alloc.free(decoded_columns);
    const null_bitmaps = try alloc.alloc([]u8, projected_chunks.len);
    errdefer alloc.free(null_bitmaps);

    var initialized_names: usize = 0;
    errdefer {
        for (column_names[0..initialized_names]) |name| alloc.free(name);
    }
    var initialized_decoded: usize = 0;
    errdefer {
        for (decoded_columns[0..initialized_decoded]) |*column| column.deinit(alloc);
    }
    var initialized_nulls: usize = 0;
    errdefer {
        for (null_bitmaps[0..initialized_nulls]) |nulls| {
            if (nulls.len > 0) alloc.free(nulls);
        }
    }

    for (projected_chunks, 0..) |input, idx| {
        try input.validate();
        var chunk = findColumnChunk(row_group, input.column_id) orelse return error.ParquetColumnNotFound;
        if (limits.page_encoding) |encoding| chunk.encoding = switch (encoding) {
            .plain => @constCast("plain"),
            .delta_binary_packed => @constCast("delta_binary_packed"),
            .delta_length_byte_array => @constCast("delta_length_byte_array"),
            .delta_byte_array => @constCast("delta_byte_array"),
            .byte_stream_split => @constCast("byte_stream_split"),
            .plain_dictionary => @constCast("plain_dictionary"),
            .rle_dictionary => @constCast("rle_dictionary"),
            else => return error.UnsupportedParquetPage,
        };
        const mode = switch (mode_request) {
            .fixed => |fixed| SupportedColumnMode{ .i64 = fixed },
            .from_inventory => try supportedColumnModeForColumnChunk(chunk),
        };
        const compression = try compressionCodecForColumnChunk(chunk);
        column_names[idx] = try alloc.dupe(u8, input.column_id);
        initialized_names += 1;
        switch (mode) {
            .i64 => |i64_mode| switch (i64_mode) {
                .required => {
                    decoded_columns[idx] = .{ .i64 = try parquet_page.scanPlainI64ColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .optional => {
                    var decoded = try parquet_page.scanOptionalPlainI64ColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .i64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .dictionary_required => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(i64, alloc, input, compression, false, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        decoded_columns[idx] = .{ .i64 = try parquet_page.scanDictionaryI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary)) };
                        null_bitmaps[idx] = &.{};
                    }
                },
                .dictionary_optional => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(i64, alloc, input, compression, true, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        var decoded = try parquet_page.scanOptionalDictionaryI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary));
                        decoded_columns[idx] = .{ .i64 = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                        decoded = undefined;
                    }
                },
                .int96_timestamp_required => {
                    decoded_columns[idx] = .{ .i64 = try parquet_page.scanPlainInt96TimestampNsColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .int96_timestamp_optional => {
                    var decoded = try parquet_page.scanOptionalPlainInt96TimestampNsColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .i64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .timestamp_millis_required, .timestamp_micros_required, .timestamp_nanos_required => {
                    const values = try parquet_page.scanPlainI64ColumnChunkAlloc(alloc, input.bytes, compression);
                    errdefer alloc.free(values);
                    try scaleTimestampNsValues(values, timestampScaleFactorForMode(i64_mode));
                    decoded_columns[idx] = .{ .i64 = values };
                    null_bitmaps[idx] = &.{};
                },
                .timestamp_millis_optional, .timestamp_micros_optional, .timestamp_nanos_optional => {
                    var decoded = try parquet_page.scanOptionalPlainI64ColumnChunkAlloc(alloc, input.bytes, compression);
                    errdefer decoded.deinit(alloc);
                    try scaleTimestampNsValues(decoded.values, timestampScaleFactorForMode(i64_mode));
                    decoded_columns[idx] = .{ .i64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .timestamp_millis_dictionary_required, .timestamp_micros_dictionary_required, .timestamp_nanos_dictionary_required => {
                    const values = try parquet_page.scanDictionaryI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary));
                    errdefer alloc.free(values);
                    try scaleTimestampNsValues(values, timestampScaleFactorForMode(i64_mode));
                    decoded_columns[idx] = .{ .i64 = values };
                    null_bitmaps[idx] = &.{};
                },
                .timestamp_millis_dictionary_optional, .timestamp_micros_dictionary_optional, .timestamp_nanos_dictionary_optional => {
                    var decoded = try parquet_page.scanOptionalDictionaryI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary));
                    errdefer decoded.deinit(alloc);
                    try scaleTimestampNsValues(decoded.values, timestampScaleFactorForMode(i64_mode));
                    decoded_columns[idx] = .{ .i64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
            },
            .i32 => |i32_mode| switch (i32_mode) {
                .required => {
                    decoded_columns[idx] = .{ .i64 = try parquet_page.scanPlainI32AsI64ColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .optional => {
                    var decoded = try parquet_page.scanOptionalPlainI32AsI64ColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .i64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .dictionary_required => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(i64, alloc, input, compression, false, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        decoded_columns[idx] = .{ .i64 = try parquet_page.scanDictionaryI32AsI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary)) };
                        null_bitmaps[idx] = &.{};
                    }
                },
                .dictionary_optional => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(i64, alloc, input, compression, true, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        var decoded = try parquet_page.scanOptionalDictionaryI32AsI64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.i64, input.dictionary));
                        decoded_columns[idx] = .{ .i64 = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                        decoded = undefined;
                    }
                },
            },
            .f64 => |f64_mode| switch (f64_mode) {
                .required => {
                    decoded_columns[idx] = .{ .f64 = try parquet_page.scanPlainF64ColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .optional => {
                    var decoded = try parquet_page.scanOptionalPlainF64ColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .f64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .dictionary_required => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(f64, alloc, input, compression, false, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        decoded_columns[idx] = .{ .f64 = try parquet_page.scanDictionaryF64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.f64, input.dictionary)) };
                        null_bitmaps[idx] = &.{};
                    }
                },
                .dictionary_optional => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const decoded = try numericDictionaryColumn(f64, alloc, input, compression, true, limits.borrow_dictionary);
                        decoded_columns[idx] = decoded.column;
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        var decoded = try parquet_page.scanOptionalDictionaryF64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.f64, input.dictionary));
                        decoded_columns[idx] = .{ .f64 = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                        decoded = undefined;
                    }
                },
                .float_required => {
                    decoded_columns[idx] = .{ .f64 = try parquet_page.scanPlainF32AsF64ColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .float_optional => {
                    var decoded = try parquet_page.scanOptionalPlainF32AsF64ColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .f64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
                .float_dictionary_required => {
                    decoded_columns[idx] = .{ .f64 = try parquet_page.scanDictionaryF32AsF64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.f64, input.dictionary)) };
                    null_bitmaps[idx] = &.{};
                },
                .float_dictionary_optional => {
                    var decoded = try parquet_page.scanOptionalDictionaryF32AsF64ColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.f64, input.dictionary));
                    decoded_columns[idx] = .{ .f64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
            },
            .decimal => |decimal_mode| {
                if (limits.decimal_representation == .native_decimal) {
                    if (row_count > (limits.max_decoded_bytes / projected_chunks.len) / (@sizeOf(i128) * 2 + @sizeOf([]u8) + 1)) return error.ParquetRowGroupTooLarge;
                    const decoded = try scanDecimalNativeAlloc(alloc, input.bytes, compression, decimal_mode, input.dictionary);
                    decoded_columns[idx] = .{ .decimal128 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                } else if (limits.decimal_representation == .exact_string) {
                    // Admit the expanded text, slice/null directories and
                    // temporary unscaled values before allocating output.
                    const bytes_per_row = @sizeOf([]u8) + @sizeOf(i128) + 1 + @as(usize, @intCast(decimal_mode.precision)) + 3;
                    if (row_count > (limits.max_decoded_bytes / projected_chunks.len) / bytes_per_row) return error.ParquetRowGroupTooLarge;
                    const decoded = try scanDecimalAsStringsAlloc(alloc, input.bytes, compression, decimal_mode, input.dictionary);
                    decoded_columns[idx] = .{ .bytes = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                } else {
                    const decoded = try scanDecimalAsF64ColumnChunkAlloc(alloc, input.bytes, compression, decimal_mode, input.dictionary);
                    decoded_columns[idx] = .{ .f64 = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                }
            },
            .bool => |bool_mode| switch (bool_mode) {
                .required => {
                    decoded_columns[idx] = .{ .bool = try parquet_page.scanPlainBoolColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .optional => {
                    var decoded = try parquet_page.scanOptionalPlainBoolColumnChunkAlloc(alloc, input.bytes, compression);
                    decoded_columns[idx] = .{ .bool = decoded.values };
                    null_bitmaps[idx] = decoded.nulls;
                    decoded = undefined;
                },
            },
            .bytes => |byte_mode| switch (byte_mode) {
                .required => {
                    if (try parquet_page.scanPackedByteArraysAlloc(alloc, input.bytes, compression, false)) |byte_block| {
                        decoded_columns[idx] = .{ .packed_bytes = byte_block };
                    } else decoded_columns[idx] = .{ .bytes = try parquet_page.scanPlainByteArrayColumnChunkAlloc(alloc, input.bytes, compression) };
                    null_bitmaps[idx] = &.{};
                },
                .optional => {
                    if (try parquet_page.scanPackedByteArraysAlloc(alloc, input.bytes, compression, true)) |packed_| {
                        var byte_block = packed_;
                        null_bitmaps[idx] = byte_block.nulls;
                        byte_block.nulls = &.{};
                        decoded_columns[idx] = .{ .packed_bytes = byte_block };
                    } else {
                        var decoded = try parquet_page.scanOptionalPlainByteArrayColumnChunkAlloc(alloc, input.bytes, compression);
                        decoded_columns[idx] = .{ .bytes = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                        decoded = undefined;
                    }
                },
                .dictionary_required => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const parsed = try parquet_page.parsePageHeader(input.bytes);
                        const payload = try parquet_page.decodePagePayloadAlloc(alloc, parsed.header, compression, input.bytes[parsed.header_len..]);
                        defer payload.deinit(alloc);
                        const decoded = try parquet_page.decodeByteDictionaryVector(alloc, parsed.header, (try parquet_page.Dictionary.values(.bytes, input.dictionary)).?, payload.bytes, false, limits.borrow_dictionary);
                        decoded_columns[idx] = if (limits.borrow_dictionary) .{ .borrowed_dictionary_bytes = decoded.values } else .{ .dictionary_bytes = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        decoded_columns[idx] = .{ .bytes = try parquet_page.scanDictionaryByteArrayColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.bytes, input.dictionary)) };
                        null_bitmaps[idx] = &.{};
                    }
                },
                .dictionary_optional => {
                    if (limits.preserve_dictionary and input.dictionary != null) {
                        const parsed = try parquet_page.parsePageHeader(input.bytes);
                        const payload = try parquet_page.decodePagePayloadAlloc(alloc, parsed.header, compression, input.bytes[parsed.header_len..]);
                        defer payload.deinit(alloc);
                        const decoded = try parquet_page.decodeByteDictionaryVector(alloc, parsed.header, (try parquet_page.Dictionary.values(.bytes, input.dictionary)).?, payload.bytes, true, limits.borrow_dictionary);
                        decoded_columns[idx] = if (limits.borrow_dictionary) .{ .borrowed_dictionary_bytes = decoded.values } else .{ .dictionary_bytes = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                    } else {
                        var decoded = try parquet_page.scanOptionalDictionaryByteArrayColumnChunkAllocCached(alloc, input.bytes, compression, try parquet_page.Dictionary.values(.bytes, input.dictionary));
                        decoded_columns[idx] = .{ .bytes = decoded.values };
                        null_bitmaps[idx] = decoded.nulls;
                        decoded = undefined;
                    }
                },
            },
        }
        initialized_decoded += 1;
        initialized_nulls += 1;
        columns[idx] = switch (decoded_columns[idx]) {
            .decimal128 => |values| blk: {
                if (values.values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{ .name = column_names[idx], .values = .{ .decimal128 = values }, .nulls = .{ .bytes = null_bitmaps[idx] } };
            },
            .i64 => |values| blk: {
                if (values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{
                    .name = column_names[idx],
                    .values = .{ .i64 = values },
                    .nulls = .{ .bytes = null_bitmaps[idx] },
                };
            },
            .f64 => |values| blk: {
                if (values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{
                    .name = column_names[idx],
                    .values = .{ .f64 = values },
                    .nulls = .{ .bytes = null_bitmaps[idx] },
                };
            },
            .bool => |values| blk: {
                if (values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{
                    .name = column_names[idx],
                    .values = .{ .bool = values },
                    .nulls = .{ .bytes = null_bitmaps[idx] },
                };
            },
            .dictionary_i64 => |values| blk: {
                if (values.indices.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{ .name = column_names[idx], .values = .{ .dictionary_i64 = values }, .nulls = .{ .bytes = null_bitmaps[idx] } };
            },
            .dictionary_f64 => |values| blk: {
                if (values.indices.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{ .name = column_names[idx], .values = .{ .dictionary_f64 = values }, .nulls = .{ .bytes = null_bitmaps[idx] } };
            },
            .dictionary_bytes, .borrowed_dictionary_bytes => |values| blk: {
                if (values.indices.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{ .name = column_names[idx], .values = .{ .dictionary_bytes = values }, .nulls = .{ .bytes = null_bitmaps[idx] } };
            },
            .packed_bytes => |byte_block| blk: {
                if (byte_block.values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{ .name = column_names[idx], .values = .{ .bytes = byte_block.values }, .nulls = .{ .bytes = null_bitmaps[idx] } };
            },
            .bytes => |values| blk: {
                if (values.len != row_count) return error.ParquetRowGroupRowCountMismatch;
                break :blk .{
                    .name = column_names[idx],
                    .values = .{ .bytes = values },
                    .nulls = .{ .bytes = null_bitmaps[idx] },
                };
            },
        };
    }

    try rowsource.validateColumns(columns, row_count);
    return .{ .row_count = row_count, .columns = columns, .column_names = column_names, .decoded_columns = decoded_columns, .null_bitmaps = null_bitmaps };
}

pub fn buildRequiredPlainI64RowGroupBatchFromObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchFromObjectRangeReaderAlloc(
        alloc,
        reader,
        null,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        .{ .fixed = .required },
        .{},
        .{},
    );
}

pub fn buildSupportedI64RowGroupBatchFromObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
) !OwnedBatch {
    return try buildSupportedI64RowGroupBatchFromObjectRangeReaderAllocWithLimits(
        alloc,
        reader,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        .{},
    );
}

pub fn buildSupportedI64RowGroupBatchFromObjectRangeReaderAllocWithLimits(
    alloc: Allocator,
    reader: ObjectRangeReader,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
    limits: MaterializationLimits,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchFromObjectRangeReaderAlloc(
        alloc,
        reader,
        null,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        .from_inventory,
        .{},
        limits,
    );
}

pub fn buildSupportedI64RowGroupBatchFromCachedObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: *ObjectRangeCache,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
) !OwnedBatch {
    return try buildSupportedI64RowGroupBatchFromCachedCoalescedObjectRangeReaderAlloc(
        alloc,
        reader,
        cache,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        .{},
    );
}

pub fn buildSupportedI64RowGroupBatchFromCoalescedObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
    coalesce_options: range_io.CoalesceOptions,
) !OwnedBatch {
    return try buildSupportedI64RowGroupBatchFromMaybeCachedCoalescedObjectRangeReaderAlloc(
        alloc,
        reader,
        null,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        coalesce_options,
        .{},
    );
}

pub fn buildSupportedI64RowGroupBatchFromCachedCoalescedObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: *ObjectRangeCache,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
    coalesce_options: range_io.CoalesceOptions,
) !OwnedBatch {
    return try buildSupportedI64RowGroupBatchFromMaybeCachedCoalescedObjectRangeReaderAlloc(
        alloc,
        reader,
        cache,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        coalesce_options,
        .{},
    );
}

pub fn buildSupportedI64RowGroupBatchFromMaybeCachedCoalescedObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
    coalesce_options: range_io.CoalesceOptions,
    limits: MaterializationLimits,
) !OwnedBatch {
    return try buildPlainI64RowGroupBatchFromObjectRangeReaderAlloc(
        alloc,
        reader,
        cache,
        inventory,
        file_id,
        row_group_ordinal,
        projected_columns,
        .from_inventory,
        coalesce_options,
        limits,
    );
}

fn buildPlainI64RowGroupBatchFromObjectRangeReaderAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache,
    inventory: external_source.Inventory,
    file_id: []const u8,
    row_group_ordinal: u32,
    projected_columns: []const []const u8,
    mode_request: PlainI64ModeRequest,
    coalesce_options: range_io.CoalesceOptions,
    limits: MaterializationLimits,
) !OwnedBatch {
    try inventory.validate();
    if (projected_columns.len == 0) return error.InvalidParquetRowGroupBatch;
    const file = inventory.fileById(file_id) orelse return error.ExternalSourceFileNotFound;
    if (row_group_ordinal >= file.row_groups.len) return error.ExternalSourceRowOutOfBounds;
    const row_group = file.row_groups[row_group_ordinal];
    _ = try admitMaterialization(row_group.row_count, projected_columns.len, limits);
    const object = try range_io.objectRefForExternalFileUri(file);

    const chunk_inputs = try alloc.alloc(ColumnChunkInput, projected_columns.len);
    errdefer alloc.free(chunk_inputs);
    const logical_reads = try alloc.alloc(range_io.RangeRead, projected_columns.len);
    defer alloc.free(logical_reads);

    for (projected_columns, 0..) |column_id, idx| {
        if (column_id.len == 0) return error.InvalidParquetRowGroupBatch;
        const chunk = findColumnChunk(row_group, column_id) orelse return error.ParquetColumnNotFound;
        logical_reads[idx] = try range_io.planColumnChunkRead(object, chunk);
        chunk_inputs[idx] = .{
            .column_id = column_id,
            .bytes = &.{},
        };
    }

    const physical_reads = try range_io.coalescePhysicalReadsAlloc(alloc, logical_reads, coalesce_options);
    defer alloc.free(physical_reads);
    try admitPhysicalReads(physical_reads, limits);
    const physical_bytes = try alloc.alloc([]u8, physical_reads.len);
    defer alloc.free(physical_bytes);
    var initialized_physical: usize = 0;
    errdefer {
        for (physical_bytes[0..initialized_physical]) |bytes| alloc.free(bytes);
    }
    for (physical_reads, 0..) |read, idx| {
        physical_bytes[idx] = try readMaybeCachedObjectRangeAlloc(alloc, reader, cache, read);
        initialized_physical += 1;
    }
    for (logical_reads, 0..) |logical, idx| {
        chunk_inputs[idx].bytes = try logicalReadSlice(logical, physical_reads, physical_bytes);
    }

    var owned = try buildPlainI64RowGroupBatchAlloc(
        alloc,
        inventory,
        file_id,
        row_group_ordinal,
        chunk_inputs,
        mode_request,
        limits,
    );
    errdefer owned.deinit(alloc);

    for (physical_bytes[0..initialized_physical]) |bytes| alloc.free(bytes);
    alloc.free(chunk_inputs);
    return owned;
}

fn logicalReadSlice(logical: range_io.RangeRead, physical_reads: []const range_io.RangeRead, physical_bytes: []const []u8) ![]const u8 {
    for (physical_reads, physical_bytes) |physical, bytes| {
        if (!readContains(physical, logical)) continue;
        const start: usize = std.math.cast(usize, logical.range.offset - physical.range.offset) orelse return error.InvalidLakeRangeRead;
        const len: usize = std.math.cast(usize, logical.range.len) orelse return error.InvalidLakeRangeRead;
        if (start > bytes.len or len > bytes.len - start) return error.InvalidLakeRangeRead;
        return bytes[start..][0..len];
    }
    return error.InvalidLakeRangeRead;
}

fn readContains(physical: range_io.RangeRead, logical: range_io.RangeRead) bool {
    if (physical.purpose != logical.purpose) return false;
    if (!std.mem.eql(u8, physical.object.bucket, logical.object.bucket)) return false;
    if (!std.mem.eql(u8, physical.object.key, logical.object.key)) return false;
    if (physical.object.byte_len != logical.object.byte_len) return false;
    if (!std.mem.eql(u8, physical.object.version.etag, logical.object.version.etag)) return false;
    if (!std.mem.eql(u8, physical.object.version.version_id, logical.object.version.version_id)) return false;
    return logical.range.offset >= physical.range.offset and logical.range.end() <= physical.range.end();
}

pub fn planRequiredPlainI64ObjectRangeRowGroupsAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
) !ObjectRangeRowGroupPlan {
    return try planObjectRangeRowGroupsAlloc(alloc, inventory, projected_columns, .none);
}

pub fn planSupportedI64ObjectRangeRowGroupsAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
) !ObjectRangeRowGroupPlan {
    return try planObjectRangeRowGroupsAlloc(alloc, inventory, projected_columns, .supported_i64);
}

fn planSupportedI64ObjectRangeRowGroupsForQueryAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    predicate: ?lake_rows.Predicate,
) !ObjectRangeRowGroupPlan {
    return try planObjectRangeRowGroupsForPredicateAlloc(alloc, inventory, projected_columns, .supported_i64, predicate);
}

pub fn querySupportedI64ObjectRangeRowsAlloc(
    alloc: Allocator,
    request: ObjectRangeRowsQueryRequest,
) !lake_rows.ScanResult {
    const maybe_binding = request.binding;
    if (maybe_binding) |binding| {
        try lake_scan_plan.validateBindingInventory(binding, request.inventory);
    } else {
        try request.inventory.validate();
        if (request.inventory.format != .parquet) return error.InvalidParquetRowGroupBatch;
        if (request.sidecars.len != 0 or request.desired_sidecars.len != 0 or request.candidates.len != 0) {
            return error.InvalidLakeSidecarSelection;
        }
    }

    const scan_columns = try rowsQueryScanColumnsAlloc(alloc, request.projected_columns, request.predicate);
    defer alloc.free(scan_columns);

    var row_group_plan = try planSupportedI64ObjectRangeRowGroupsForQueryAlloc(alloc, request.inventory, scan_columns, request.predicate);
    defer row_group_plan.deinit(alloc);

    if (row_group_plan.row_groups.len == 0) {
        return .{
            .rows = try alloc.alloc(lake_rows.ProjectedRow, 0),
            .total = 0,
        };
    }

    var source = if (request.cache) |cache|
        try ObjectRangeRowGroupSource.initWithCacheAndCoalesceOptions(
            request.reader,
            cache,
            request.inventory,
            row_group_plan.row_groups,
            request.coalesce_options,
        )
    else
        try ObjectRangeRowGroupSource.initWithCoalesceOptions(
            request.reader,
            request.inventory,
            row_group_plan.row_groups,
            request.coalesce_options,
        );
    defer source.deinit(alloc);
    source.materialization_limits = request.materialization_limits;

    const scan_request: lake_rows.ScanRequest = .{
        .projected_columns = request.projected_columns,
        .predicate = request.predicate,
        .limit = request.limit,
        .deleted_row_refs = request.deleted_row_refs,
        .deleted_row_filter = inventoryDeletedRowFilter(&request.inventory),
        .limits = request.scan_limits,
    };
    if (maybe_binding) |binding| {
        const base_source = try binding.toManifestBaseSource(request.inventory.snapshot_id, null);
        var sidecar_result = try lake_rows.scanRowsWithAutomaticSidecarsAlloc(alloc, source.rowSource(), .{
            .scan = scan_request,
            .base_source = base_source,
            .sidecars = request.sidecars,
            .desired_sidecars = request.desired_sidecars,
            .sidecar_policy = request.sidecar_policy,
            .candidates = request.candidates,
        });
        errdefer sidecar_result.deinit(alloc);
        return .{
            .rows = sidecar_result.rows,
            .total = sidecar_result.total,
        };
    }

    return try lake_rows.scanRowsAlloc(alloc, source.rowSource(), scan_request);
}

pub fn executeSupportedI64ObjectRangeExpressionAggregatesAlloc(
    alloc: Allocator,
    request: ObjectRangeExpressionAggregateRequest,
) !lake_rows.ExpressionAggregateResult {
    const maybe_binding = request.binding;
    if (maybe_binding) |binding| {
        try lake_scan_plan.validateBindingInventory(binding, request.inventory);
    } else {
        try request.inventory.validate();
        if (request.inventory.format != .parquet) return error.InvalidParquetRowGroupBatch;
    }

    const scan_columns = try expressionAggregateScanColumnsAlloc(alloc, request.aggregate.expressions);
    defer alloc.free(scan_columns);
    if (scan_columns.len == 0) return error.UnsupportedLakeRowsExpressionAggregate;

    var row_group_plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, request.inventory, scan_columns);
    defer row_group_plan.deinit(alloc);

    if (row_group_plan.row_groups.len == 0) {
        const EmptySource = struct {
            fn next(_: *anyopaque, _: Allocator) !?rowsource.ColumnBatch {
                return null;
            }
        };
        var dummy: u8 = 0;
        const source = rowsource.Source{
            .kind = sourceKindForInventoryFormat(request.inventory.format),
            .ctx = &dummy,
            .next_batch = EmptySource.next,
        };
        var aggregate = request.aggregate;
        aggregate.deleted_row_filter = inventoryDeletedRowFilter(&request.inventory);
        return try lake_rows.executeExpressionAggregatesAlloc(alloc, source, aggregate, null);
    }

    var source = if (request.cache) |cache|
        try ObjectRangeRowGroupSource.initWithCacheAndCoalesceOptions(
            request.reader,
            cache,
            request.inventory,
            row_group_plan.row_groups,
            request.coalesce_options,
        )
    else
        try ObjectRangeRowGroupSource.initWithCoalesceOptions(
            request.reader,
            request.inventory,
            row_group_plan.row_groups,
            request.coalesce_options,
        );
    defer source.deinit(alloc);

    source.materialization_limits = request.materialization_limits;
    var aggregate = request.aggregate;
    aggregate.deleted_row_filter = inventoryDeletedRowFilter(&request.inventory);
    return try lake_rows.executeExpressionAggregatesAlloc(alloc, source.rowSource(), aggregate, null);
}

fn inventoryDeletedRowFilter(inventory: *const external_source.Inventory) ?lake_rows.DeletedRowFilter {
    if (inventory.deleted_row_groups.len == 0) return null;
    return .{ .ctx = inventory, .contains_fn = inventoryContainsDeletedRow };
}

fn inventoryContainsDeletedRow(ctx: *const anyopaque, row_ref: rowsource.RowRef) bool {
    const inventory: *const external_source.Inventory = @ptrCast(@alignCast(ctx));
    const external = switch (row_ref) {
        .external => |value| value,
        else => return false,
    };
    if (!std.mem.eql(u8, external.source_id, inventory.source_id) or
        !std.mem.eql(u8, external.snapshot_id, inventory.snapshot_id)) return false;
    return inventory.isDeleted(external.file_id, external.row_group_ordinal, external.row_ordinal);
}

fn rowsQueryScanColumnsAlloc(
    alloc: Allocator,
    projected_columns: []const []const u8,
    predicate: ?lake_rows.Predicate,
) ![][]const u8 {
    if (projected_columns.len == 0) return error.InvalidLakeRowsQuery;
    var needs_predicate_column = false;
    if (predicate) |pred| {
        if (pred.column.len == 0) return error.InvalidLakeRowsQuery;
        needs_predicate_column = !containsColumn(projected_columns, pred.column);
    }

    const len = projected_columns.len + @intFromBool(needs_predicate_column);
    const scan_columns = try alloc.alloc([]const u8, len);
    errdefer alloc.free(scan_columns);
    for (projected_columns, 0..) |column, idx| {
        if (column.len == 0) return error.InvalidLakeRowsQuery;
        scan_columns[idx] = column;
    }
    if (needs_predicate_column) {
        scan_columns[projected_columns.len] = predicate.?.column;
    }
    return scan_columns;
}

fn expressionAggregateScanColumnsAlloc(
    alloc: Allocator,
    expressions: []const algebraic_segment.ExpressionSpec,
) ![][]const u8 {
    var columns = std.ArrayListUnmanaged([]const u8).empty;
    errdefer columns.deinit(alloc);
    for (expressions) |expression| {
        if (expression.op == .count) continue;
        if (expression.value_column.len == 0) return error.InvalidLakeRowsQuery;
        if (!containsColumn(columns.items, expression.value_column)) {
            try columns.append(alloc, expression.value_column);
        }
    }
    return try columns.toOwnedSlice(alloc);
}

fn sourceKindForInventoryFormat(format: external_source.Format) rowsource.SourceKind {
    return switch (format) {
        .parquet => .external_parquet,
        .iceberg => .external_iceberg,
        .lance => .external_lance,
    };
}

fn containsColumn(columns: []const []const u8, column: []const u8) bool {
    for (columns) |candidate| {
        if (std.mem.eql(u8, candidate, column)) return true;
    }
    return false;
}

pub fn discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    raw_inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    footer_probe_bytes: u64,
) !DiscoveredObjectRangeRowGroupPlan {
    return try discoverSupportedI64ObjectRangeRowGroupsFromMaybeCachedFootersAlloc(
        alloc,
        reader,
        null,
        raw_inventory,
        projected_columns,
        footer_probe_bytes,
    );
}

pub fn discoverSupportedI64ObjectRangeRowGroupsFromCachedFootersAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: *ObjectRangeCache,
    raw_inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    footer_probe_bytes: u64,
) !DiscoveredObjectRangeRowGroupPlan {
    return try discoverSupportedI64ObjectRangeRowGroupsFromMaybeCachedFootersAlloc(
        alloc,
        reader,
        cache,
        raw_inventory,
        projected_columns,
        footer_probe_bytes,
    );
}

fn discoverSupportedI64ObjectRangeRowGroupsFromMaybeCachedFootersAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache,
    raw_inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    footer_probe_bytes: u64,
) !DiscoveredObjectRangeRowGroupPlan {
    try raw_inventory.validate();
    if (raw_inventory.format != .parquet and raw_inventory.format != .iceberg) return error.InvalidParquetRowGroupBatch;
    if (raw_inventory.files.len == 0) return error.InvalidParquetRowGroupBatch;
    if (footer_probe_bytes == 0) return error.InvalidLakeRangeRead;

    const footers = try alloc.alloc(parquet_metadata.FileFooter, raw_inventory.files.len);
    errdefer alloc.free(footers);
    var initialized_footers: usize = 0;
    errdefer {
        for (footers[0..initialized_footers]) |*entry| entry.footer.deinit(alloc);
    }

    for (raw_inventory.files, 0..) |file, idx| {
        const object = try range_io.objectRefForExternalFileUri(file);
        const tail_read = try range_io.planParquetFooterRead(object, footer_probe_bytes);
        const tail = try readMaybeCachedObjectRangeAlloc(alloc, reader, cache, tail_read);
        defer alloc.free(tail);

        const preflight = try parquet_footer.parseFooterPreflight(object.byte_len, tail_read.range.offset, tail);
        const metadata_bytes = if (preflight.metadataSlice(tail)) |slice|
            try alloc.dupe(u8, slice)
        else blk: {
            const read = try parquet_footer.planFooterMetadataRead(object, tail_read.range.offset, tail);
            break :blk try readMaybeCachedObjectRangeAlloc(alloc, reader, cache, read);
        };
        defer alloc.free(metadata_bytes);

        footers[idx] = .{
            .file_id = file.file_id,
            .footer = try parquet_metadata.parseFooterMetadataAlloc(alloc, metadata_bytes, file.byte_len),
        };
        initialized_footers += 1;
    }

    var enriched = try parquet_metadata.enrichInventoryFilesWithFootersAlloc(alloc, raw_inventory, footers);
    errdefer enriched.deinit(alloc);
    var row_group_plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, enriched, projected_columns);
    errdefer row_group_plan.deinit(alloc);

    for (footers[0..initialized_footers]) |*entry| entry.footer.deinit(alloc);
    alloc.free(footers);

    return .{
        .inventory = enriched,
        .row_group_plan = row_group_plan,
    };
}

fn readMaybeCachedObjectRangeAlloc(
    alloc: Allocator,
    reader: ObjectRangeReader,
    cache: ?*ObjectRangeCache,
    read: range_io.RangeRead,
) ![]u8 {
    if (cache) |range_cache| {
        return try range_cache.readAlloc(alloc, reader, read);
    }
    return try readObjectRangeAlloc(alloc, reader, read);
}

fn readObjectRangeAlloc(alloc: Allocator, reader: ObjectRangeReader, read: range_io.RangeRead) ![]u8 {
    return try reader.readPlannedAlloc(alloc, read);
}

const RowGroupPlanValidation = enum {
    none,
    supported_i64,
};

fn planObjectRangeRowGroupsAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    validation: RowGroupPlanValidation,
) !ObjectRangeRowGroupPlan {
    return try planObjectRangeRowGroupsForPredicateAlloc(alloc, inventory, projected_columns, validation, null);
}

fn planObjectRangeRowGroupsForPredicateAlloc(
    alloc: Allocator,
    inventory: external_source.Inventory,
    projected_columns: []const []const u8,
    validation: RowGroupPlanValidation,
    predicate: ?lake_rows.Predicate,
) !ObjectRangeRowGroupPlan {
    try inventory.validate();
    if (inventory.format != .parquet and inventory.format != .iceberg) return error.InvalidParquetRowGroupBatch;
    if (projected_columns.len == 0) return error.InvalidParquetRowGroupBatch;
    for (projected_columns) |column| {
        if (column.len == 0) return error.InvalidParquetRowGroupBatch;
    }

    var total_row_groups: usize = 0;
    for (inventory.files) |file| {
        if (!fileMayMatchPredicate(file, predicate)) continue;
        for (file.row_groups) |row_group| {
            if (row_group.row_count == 0) continue;
            for (projected_columns) |column| {
                const chunk = findColumnChunk(row_group, column) orelse return error.ParquetColumnNotFound;
                try validatePlannedChunk(inventory.format, chunk, validation);
            }
            if (!rowGroupMayMatchPredicate(row_group, predicate)) continue;
            total_row_groups += 1;
        }
    }
    if (total_row_groups == 0 and predicate == null) return error.InvalidParquetRowGroupBatch;

    const row_groups = try alloc.alloc(ObjectRangeRowGroupInput, total_row_groups);
    errdefer alloc.free(row_groups);
    var out_idx: usize = 0;
    for (inventory.files) |file| {
        if (!fileMayMatchPredicate(file, predicate)) continue;
        for (file.row_groups) |row_group| {
            if (row_group.row_count == 0) continue;
            if (!rowGroupMayMatchPredicate(row_group, predicate)) continue;
            row_groups[out_idx] = .{
                .file_id = file.file_id,
                .row_group_ordinal = row_group.ordinal,
                .projected_columns = projected_columns,
            };
            out_idx += 1;
        }
    }

    return .{ .row_groups = row_groups };
}

fn fileMayMatchPredicate(file: external_source.FileEntry, predicate: ?lake_rows.Predicate) bool {
    const pred = predicate orelse return true;
    const partition = findPartitionValue(file, pred.column) orelse return true;
    return partitionMayMatchPredicate(partition, pred);
}

fn partitionMayMatchPredicate(partition: external_source.PartitionValue, predicate: lake_rows.Predicate) bool {
    return switch (predicate.op) {
        .eq_bytes => std.mem.eql(u8, partition.string_value, predicate.bytes_value),
        .eq_i64 => {
            const value = std.fmt.parseInt(i64, partition.string_value, 10) catch return true;
            return value == predicate.i64_value;
        },
        .eq_f64 => {
            const value = std.fmt.parseFloat(f64, partition.string_value) catch return true;
            return value == predicate.f64_value;
        },
        .eq_bool => {
            if (std.mem.eql(u8, partition.string_value, "true")) return predicate.bool_value;
            if (std.mem.eql(u8, partition.string_value, "false")) return !predicate.bool_value;
            return true;
        },
    };
}

fn rowGroupMayMatchPredicate(row_group: external_source.RowGroup, predicate: ?lake_rows.Predicate) bool {
    const pred = predicate orelse return true;
    const chunk = findColumnChunk(row_group, pred.column) orelse return true;
    return switch (pred.op) {
        .eq_i64 => blk: {
            if (chunk.stats_min_i64) |min| {
                const max = chunk.stats_max_i64 orelse return true;
                break :blk pred.i64_value >= min and pred.i64_value <= max;
            }
            const min = chunk.stats_min_f64 orelse return true;
            const max = chunk.stats_max_f64 orelse return true;
            const value: f64 = @floatFromInt(pred.i64_value);
            break :blk value >= min and value <= max;
        },
        .eq_f64 => blk: {
            if (chunk.stats_min_f64) |min| {
                const max = chunk.stats_max_f64 orelse return true;
                break :blk pred.f64_value >= min and pred.f64_value <= max;
            }
            const value = exactI64FromF64(pred.f64_value) orelse break :blk false;
            const min = chunk.stats_min_i64 orelse return true;
            const max = chunk.stats_max_i64 orelse return true;
            break :blk value >= min and value <= max;
        },
        .eq_bytes => blk: {
            const min = chunk.stats_min_bytes orelse return true;
            const max = chunk.stats_max_bytes orelse return true;
            break :blk std.mem.order(u8, pred.bytes_value, min) != .lt and std.mem.order(u8, pred.bytes_value, max) != .gt;
        },
        .eq_bool => blk: {
            const min = chunk.stats_min_bool orelse return true;
            const max = chunk.stats_max_bool orelse return true;
            if (min == max) break :blk pred.bool_value == min;
            break :blk true;
        },
    };
}

fn exactI64FromF64(value: f64) ?i64 {
    if (!std.math.isFinite(value)) return null;
    if (@trunc(value) != value) return null;
    if (value < @as(f64, @floatFromInt(std.math.minInt(i64)))) return null;
    if (value > @as(f64, @floatFromInt(std.math.maxInt(i64)))) return null;
    const as_i64: i64 = @intFromFloat(value);
    if (@as(f64, @floatFromInt(as_i64)) != value) return null;
    return as_i64;
}

fn findPartitionValue(file: external_source.FileEntry, column_id: []const u8) ?external_source.PartitionValue {
    for (file.partition_values) |partition| {
        if (std.mem.eql(u8, partition.column_id, column_id)) return partition;
    }
    return null;
}

fn validatePlannedChunk(format: external_source.Format, chunk: external_source.ColumnChunk, validation: RowGroupPlanValidation) !void {
    if (format == .iceberg and chunk.field_id == null) return error.UnsupportedIcebergSchemaEvolution;
    switch (validation) {
        .none => {},
        .supported_i64 => {
            _ = try supportedColumnModeForColumnChunk(chunk);
            _ = try compressionCodecForColumnChunk(chunk);
        },
    }
}

fn findColumnChunk(row_group: external_source.RowGroup, column_id: []const u8) ?external_source.ColumnChunk {
    for (row_group.column_chunks) |chunk| {
        if (std.mem.eql(u8, chunk.column_id, column_id)) return chunk;
    }
    return null;
}

fn plainI64ModeForColumnChunk(chunk: external_source.ColumnChunk) !PlainI64Mode {
    if (chunk.physical_type.len != 0 and !std.ascii.eqlIgnoreCase(chunk.physical_type, "int64")) return error.UnsupportedParquetPage;
    if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return if (chunk.nullable) .optional else .required;
    if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
        std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
    {
        return if (chunk.nullable) .dictionary_optional else .dictionary_required;
    }
    return error.UnsupportedParquetPage;
}

fn timestampI64ModeForColumnChunk(chunk: external_source.ColumnChunk, unit: TimestampUnit) !PlainI64Mode {
    if (chunk.physical_type.len != 0 and !std.ascii.eqlIgnoreCase(chunk.physical_type, "int64")) return error.UnsupportedParquetPage;
    if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) {
        return switch (unit) {
            .millis => if (chunk.nullable) .timestamp_millis_optional else .timestamp_millis_required,
            .micros => if (chunk.nullable) .timestamp_micros_optional else .timestamp_micros_required,
            .nanos => if (chunk.nullable) .timestamp_nanos_optional else .timestamp_nanos_required,
        };
    }
    if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
        std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
    {
        return switch (unit) {
            .millis => if (chunk.nullable) .timestamp_millis_dictionary_optional else .timestamp_millis_dictionary_required,
            .micros => if (chunk.nullable) .timestamp_micros_dictionary_optional else .timestamp_micros_dictionary_required,
            .nanos => if (chunk.nullable) .timestamp_nanos_dictionary_optional else .timestamp_nanos_dictionary_required,
        };
    }
    return error.UnsupportedParquetPage;
}

fn supportedColumnModeForColumnChunk(input: external_source.ColumnChunk) !SupportedColumnMode {
    var chunk = input;
    const delta_integer = std.mem.eql(u8, chunk.encoding, "delta_binary_packed");
    const delta_bytes = std.mem.eql(u8, chunk.encoding, "delta_length_byte_array") or std.mem.eql(u8, chunk.encoding, "delta_byte_array");
    const split = std.mem.eql(u8, chunk.encoding, "byte_stream_split");
    if (delta_integer or delta_bytes or split) {
        const integer = std.mem.eql(u8, chunk.physical_type, "int32") or std.mem.eql(u8, chunk.physical_type, "int64");
        const bytes = std.mem.eql(u8, chunk.physical_type, "byte_array");
        const fixed = std.mem.eql(u8, chunk.physical_type, "fixed_len_byte_array") and std.mem.eql(u8, chunk.logical_type, "decimal");
        const number = std.mem.eql(u8, chunk.physical_type, "float") or std.mem.eql(u8, chunk.physical_type, "double");
        if ((delta_integer and !integer) or (delta_bytes and !bytes) or (split and !integer and !number and !fixed)) return error.UnsupportedParquetPage;
        chunk.encoding = @constCast("plain");
    }
    if (std.mem.startsWith(u8, chunk.logical_type, "uint") or std.mem.eql(u8, chunk.logical_type, "unsupported")) return error.UnsupportedParquetPage;
    if (std.mem.startsWith(u8, chunk.logical_type, "int")) {
        const physical = if (std.mem.eql(u8, chunk.logical_type, "int64")) "int64" else "int32";
        if (!std.ascii.eqlIgnoreCase(chunk.physical_type, physical)) return error.UnsupportedParquetPage;
    }
    if (std.ascii.eqlIgnoreCase(chunk.logical_type, "decimal")) {
        return .{ .decimal = try decimalModeForColumnChunk(chunk) };
    }
    if (chunk.physical_type.len == 0 or std.ascii.eqlIgnoreCase(chunk.physical_type, "int64")) {
        if (timestampUnitForLogicalType(chunk.logical_type)) |unit| {
            return .{ .i64 = try timestampI64ModeForColumnChunk(chunk, unit) };
        }
        return .{ .i64 = try plainI64ModeForColumnChunk(chunk) };
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "int32")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .i32 = if (chunk.nullable) .optional else .required };
        if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
            std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
        {
            return .{ .i32 = if (chunk.nullable) .dictionary_optional else .dictionary_required };
        }
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "int96")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .i64 = if (chunk.nullable) .int96_timestamp_optional else .int96_timestamp_required };
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "double")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .f64 = if (chunk.nullable) .optional else .required };
        if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
            std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
        {
            return .{ .f64 = if (chunk.nullable) .dictionary_optional else .dictionary_required };
        }
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "float")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .f64 = if (chunk.nullable) .float_optional else .float_required };
        if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
            std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
        {
            return .{ .f64 = if (chunk.nullable) .float_dictionary_optional else .float_dictionary_required };
        }
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "boolean")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .bool = if (chunk.nullable) .optional else .required };
    }
    if (std.ascii.eqlIgnoreCase(chunk.physical_type, "byte_array")) {
        if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) return .{ .bytes = if (chunk.nullable) .optional else .required };
        if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
            std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
        {
            return .{ .bytes = if (chunk.nullable) .dictionary_optional else .dictionary_required };
        }
    }
    return error.UnsupportedParquetPage;
}

fn decimalModeForColumnChunk(chunk: external_source.ColumnChunk) !DecimalMode {
    try @import("lake_decimal.zig").validate(chunk.decimal_precision, chunk.decimal_scale);
    const physical: DecimalPhysical = if (std.ascii.eqlIgnoreCase(chunk.physical_type, "int32"))
        .int32
    else if (chunk.physical_type.len == 0 or std.ascii.eqlIgnoreCase(chunk.physical_type, "int64"))
        .int64
    else if (std.ascii.eqlIgnoreCase(chunk.physical_type, "byte_array"))
        .byte_array
    else if (std.ascii.eqlIgnoreCase(chunk.physical_type, "fixed_len_byte_array"))
        .fixed_len_byte_array
    else
        return error.UnsupportedParquetPage;
    const type_length: usize = if (physical == .fixed_len_byte_array) blk: {
        if (chunk.type_length <= 0 or chunk.type_length > 16) return error.UnsupportedParquetPage;
        break :blk @intCast(chunk.type_length);
    } else 0;
    if (chunk.encoding.len == 0 or std.ascii.eqlIgnoreCase(chunk.encoding, "plain")) {
        return .{
            .physical = physical,
            .nullable = chunk.nullable,
            .dictionary = false,
            .scale = chunk.decimal_scale,
            .precision = chunk.decimal_precision,
            .type_length = type_length,
        };
    }
    if (std.ascii.eqlIgnoreCase(chunk.encoding, "rle_dictionary") or
        std.ascii.eqlIgnoreCase(chunk.encoding, "plain_dictionary"))
    {
        return .{
            .physical = physical,
            .nullable = chunk.nullable,
            .dictionary = true,
            .scale = chunk.decimal_scale,
            .precision = chunk.decimal_precision,
            .type_length = type_length,
        };
    }
    return error.UnsupportedParquetPage;
}

const TimestampUnit = enum {
    millis,
    micros,
    nanos,
};

fn timestampUnitForLogicalType(logical_type: []const u8) ?TimestampUnit {
    if (std.ascii.eqlIgnoreCase(logical_type, "timestamp_millis")) return .millis;
    if (std.ascii.eqlIgnoreCase(logical_type, "timestamp_micros")) return .micros;
    if (std.ascii.eqlIgnoreCase(logical_type, "timestamp_nanos")) return .nanos;
    return null;
}

fn timestampScaleFactorForMode(mode: PlainI64Mode) i64 {
    return switch (mode) {
        .timestamp_millis_required,
        .timestamp_millis_optional,
        .timestamp_millis_dictionary_required,
        .timestamp_millis_dictionary_optional,
        => 1_000_000,
        .timestamp_micros_required,
        .timestamp_micros_optional,
        .timestamp_micros_dictionary_required,
        .timestamp_micros_dictionary_optional,
        => 1_000,
        .timestamp_nanos_required,
        .timestamp_nanos_optional,
        .timestamp_nanos_dictionary_required,
        .timestamp_nanos_dictionary_optional,
        => 1,
        else => unreachable,
    };
}

fn scaleTimestampNsValues(values: []i64, scale_factor: i64) !void {
    if (scale_factor == 1) return;
    for (values) |*value| {
        value.* = std.math.mul(i64, value.*, scale_factor) catch return error.InvalidParquetPage;
    }
}

fn scanDecimalAsF64ColumnChunkAlloc(
    alloc: Allocator,
    bytes: []const u8,
    compression: parquet_page.CompressionCodec,
    mode: DecimalMode,
    dictionary: ?*const parquet_page.Dictionary,
) !parquet_page.NullableF64Values {
    const unscaled = switch (mode.physical) {
        .int32 => try scanDecimalInt32UnscaledAlloc(alloc, bytes, compression, mode, dictionary),
        .int64 => try scanDecimalInt64UnscaledAlloc(alloc, bytes, compression, mode, dictionary),
        .byte_array => try scanDecimalByteArrayUnscaledAlloc(alloc, bytes, compression, mode, dictionary),
        .fixed_len_byte_array => try scanDecimalFixedLenByteArrayUnscaledAlloc(alloc, bytes, compression, mode, dictionary),
    };
    errdefer {
        alloc.free(unscaled.values);
        if (unscaled.nulls.len > 0) alloc.free(unscaled.nulls);
    }

    const values = try alloc.alloc(f64, unscaled.values.len);
    errdefer alloc.free(values);
    const divisor = try decimalScaleDivisor(mode.scale);
    for (unscaled.values, values) |value, *out| {
        out.* = @as(f64, @floatFromInt(value)) / divisor;
    }

    alloc.free(unscaled.values);
    return .{
        .values = values,
        .nulls = unscaled.nulls,
    };
}

fn scanDecimalInt32UnscaledAlloc(
    alloc: Allocator,
    bytes: []const u8,
    compression: parquet_page.CompressionCodec,
    mode: DecimalMode,
    dictionary: ?*const parquet_page.Dictionary,
) !parquet_page.NullableI64Values {
    if (mode.dictionary) {
        if (mode.nullable) return try parquet_page.scanOptionalDictionaryI32AsI64ColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.i64, dictionary));
        return .{
            .values = try parquet_page.scanDictionaryI32AsI64ColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.i64, dictionary)),
            .nulls = &.{},
        };
    }
    if (mode.nullable) return try parquet_page.scanOptionalPlainI32AsI64ColumnChunkAlloc(alloc, bytes, compression);
    return .{
        .values = try parquet_page.scanPlainI32AsI64ColumnChunkAlloc(alloc, bytes, compression),
        .nulls = &.{},
    };
}

fn scanDecimalInt64UnscaledAlloc(
    alloc: Allocator,
    bytes: []const u8,
    compression: parquet_page.CompressionCodec,
    mode: DecimalMode,
    dictionary: ?*const parquet_page.Dictionary,
) !parquet_page.NullableI64Values {
    if (mode.dictionary) {
        if (mode.nullable) return try parquet_page.scanOptionalDictionaryI64ColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.i64, dictionary));
        return .{
            .values = try parquet_page.scanDictionaryI64ColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.i64, dictionary)),
            .nulls = &.{},
        };
    }
    if (mode.nullable) return try parquet_page.scanOptionalPlainI64ColumnChunkAlloc(alloc, bytes, compression);
    return .{
        .values = try parquet_page.scanPlainI64ColumnChunkAlloc(alloc, bytes, compression),
        .nulls = &.{},
    };
}

fn scanDecimalByteArrayUnscaledAlloc(alloc: Allocator, bytes: []const u8, compression: parquet_page.CompressionCodec, mode: DecimalMode, dictionary: ?*const parquet_page.Dictionary) !parquet_page.NullableI64Values {
    return decimalBytesToUnscaledI64Alloc(alloc, try scanDecimalBytesAlloc(alloc, bytes, compression, mode, dictionary));
}
fn scanDecimalFixedLenByteArrayUnscaledAlloc(alloc: Allocator, bytes: []const u8, compression: parquet_page.CompressionCodec, mode: DecimalMode, dictionary: ?*const parquet_page.Dictionary) !parquet_page.NullableI64Values {
    if (mode.type_length == 0 or mode.type_length > 8) return error.UnsupportedParquetPage;
    return decimalBytesToUnscaledI64Alloc(alloc, try scanDecimalBytesAlloc(alloc, bytes, compression, mode, dictionary));
}
fn scanDecimalBytesAlloc(alloc: Allocator, bytes: []const u8, compression: parquet_page.CompressionCodec, mode: DecimalMode, dictionary: ?*const parquet_page.Dictionary) !parquet_page.NullableByteArrayValues {
    if (mode.physical == .byte_array) {
        const decoded = if (mode.dictionary) blk: {
            if (mode.nullable) break :blk try parquet_page.scanOptionalDictionaryByteArrayColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.bytes, dictionary));
            break :blk parquet_page.NullableByteArrayValues{
                .values = try parquet_page.scanDictionaryByteArrayColumnChunkAllocCached(alloc, bytes, compression, try parquet_page.Dictionary.values(.bytes, dictionary)),
                .nulls = &.{},
            };
        } else blk: {
            if (mode.nullable) break :blk try parquet_page.scanOptionalPlainByteArrayColumnChunkAlloc(alloc, bytes, compression);
            break :blk parquet_page.NullableByteArrayValues{
                .values = try parquet_page.scanPlainByteArrayColumnChunkAlloc(alloc, bytes, compression),
                .nulls = &.{},
            };
        };
        return decoded;
    }
    if (mode.physical != .fixed_len_byte_array or mode.type_length == 0 or mode.type_length > 16) return error.UnsupportedParquetPage;
    const decoded = if (mode.dictionary) blk: {
        if (mode.nullable) break :blk try parquet_page.scanOptionalDictionaryFixedLenByteArrayColumnChunkAllocCached(alloc, bytes, compression, mode.type_length, try parquet_page.Dictionary.values(.bytes, dictionary));
        break :blk parquet_page.NullableByteArrayValues{
            .values = try parquet_page.scanDictionaryFixedLenByteArrayColumnChunkAllocCached(alloc, bytes, compression, mode.type_length, try parquet_page.Dictionary.values(.bytes, dictionary)),
            .nulls = &.{},
        };
    } else blk: {
        if (mode.nullable) break :blk try parquet_page.scanOptionalPlainFixedLenByteArrayColumnChunkAlloc(alloc, bytes, compression, mode.type_length);
        break :blk parquet_page.NullableByteArrayValues{
            .values = try parquet_page.scanPlainFixedLenByteArrayColumnChunkAlloc(alloc, bytes, compression, mode.type_length),
            .nulls = &.{},
        };
    };
    return decoded;
}
fn scanDecimalNativeAlloc(alloc: Allocator, bytes: []const u8, compression: parquet_page.CompressionCodec, mode: DecimalMode, dictionary: ?*const parquet_page.Dictionary) !struct { values: rowsource.Decimal128, nulls: []u8 } {
    const decimal = @import("lake_decimal.zig");
    if (mode.physical == .int32 or mode.physical == .int64) {
        var input = if (mode.physical == .int32) try scanDecimalInt32UnscaledAlloc(alloc, bytes, compression, mode, dictionary) else try scanDecimalInt64UnscaledAlloc(alloc, bytes, compression, mode, dictionary);
        defer input.deinit(alloc);
        const values = try alloc.alloc(i128, input.values.len);
        errdefer alloc.free(values);
        for (input.values, values, 0..) |value, *out, index| {
            out.* = if (input.nulls.len != 0 and input.nulls[index] != 0) 0 else value;
            try decimal.validateCoefficient(out.*, mode.precision, mode.scale);
        }
        const nulls = input.nulls;
        input.nulls = &.{};
        return .{ .values = .{ .values = values, .precision = mode.precision, .scale = mode.scale }, .nulls = nulls };
    }
    var input = try scanDecimalBytesAlloc(alloc, bytes, compression, mode, dictionary);
    defer input.deinit(alloc);
    const values = try alloc.alloc(i128, input.values.len);
    errdefer alloc.free(values);
    for (input.values, values, 0..) |value, *out, index| {
        out.* = if (input.nulls.len != 0 and input.nulls[index] != 0) 0 else try decimal.signedBigEndian(value);
        try decimal.validateCoefficient(out.*, mode.precision, mode.scale);
    }
    const nulls = input.nulls;
    input.nulls = &.{};
    return .{ .values = .{ .values = values, .precision = mode.precision, .scale = mode.scale }, .nulls = nulls };
}
fn scanDecimalAsStringsAlloc(alloc: Allocator, bytes: []const u8, compression: parquet_page.CompressionCodec, mode: DecimalMode, dictionary: ?*const parquet_page.Dictionary) !parquet_page.NullableByteArrayValues {
    const decimal = @import("lake_decimal.zig");
    if (mode.physical == .int32 or mode.physical == .int64) {
        var input = if (mode.physical == .int32) try scanDecimalInt32UnscaledAlloc(alloc, bytes, compression, mode, dictionary) else try scanDecimalInt64UnscaledAlloc(alloc, bytes, compression, mode, dictionary);
        defer input.deinit(alloc);
        const values = try alloc.alloc([]u8, input.values.len);
        errdefer alloc.free(values);
        var initialized: usize = 0;
        errdefer for (values[0..initialized]) |value| alloc.free(value);
        for (input.values, values, 0..) |value, *out, index| {
            out.* = try decimal.formatAlloc(alloc, if (input.nulls.len != 0 and input.nulls[index] != 0) 0 else value, mode.precision, mode.scale);
            initialized += 1;
        }
        const nulls = input.nulls;
        input.nulls = &.{};
        return .{ .values = values, .nulls = nulls };
    }
    var input = try scanDecimalBytesAlloc(alloc, bytes, compression, mode, dictionary);
    defer input.deinit(alloc);
    const values = try alloc.alloc([]u8, input.values.len);
    errdefer alloc.free(values);
    var initialized: usize = 0;
    errdefer for (values[0..initialized]) |value| alloc.free(value);
    for (input.values, values, 0..) |value, *out, index| {
        const unscaled = if (input.nulls.len != 0 and input.nulls[index] != 0) 0 else try decimal.signedBigEndian(value);
        out.* = try decimal.formatAlloc(alloc, unscaled, mode.precision, mode.scale);
        initialized += 1;
    }
    const nulls = input.nulls;
    input.nulls = &.{};
    return .{ .values = values, .nulls = nulls };
}
fn decimalBytesToUnscaledI64Alloc(
    alloc: Allocator,
    decoded: parquet_page.NullableByteArrayValues,
) !parquet_page.NullableI64Values {
    var input = decoded;
    defer {
        parquet_page.freePlainByteArrays(alloc, input.values);
        if (input.nulls.len > 0) alloc.free(input.nulls);
    }

    const values = try alloc.alloc(i64, input.values.len);
    errdefer alloc.free(values);
    for (input.values, 0..) |bytes, idx| {
        if (input.nulls.len > 0 and input.nulls[idx] != 0) {
            values[idx] = 0;
            continue;
        }
        values[idx] = try signedBigEndianDecimalBytesToI64(bytes);
    }

    const nulls = input.nulls;
    input.nulls = &.{};
    return .{
        .values = values,
        .nulls = nulls,
    };
}

fn signedBigEndianDecimalBytesToI64(bytes: []const u8) !i64 {
    if (bytes.len == 0) return error.InvalidParquetPage;
    if (bytes.len > 8) return error.UnsupportedParquetPage;
    var raw: u64 = 0;
    for (bytes) |byte| raw = (raw << 8) | byte;
    if ((bytes[0] & 0x80) != 0 and bytes.len < 8) {
        const bit_count: u6 = @intCast(bytes.len * 8);
        raw |= (~@as(u64, 0)) << bit_count;
    }
    return @as(i64, @bitCast(raw));
}

fn decimalScaleDivisor(scale: i32) !f64 {
    if (scale < 0) return error.UnsupportedParquetPage;
    var divisor: f64 = 1;
    const scale_count: usize = @intCast(scale);
    for (0..scale_count) |_| divisor *= 10;
    return divisor;
}

pub fn compressionCodecForColumnChunk(chunk: external_source.ColumnChunk) !parquet_page.CompressionCodec {
    if (chunk.compression_codec.len == 0 or
        std.ascii.eqlIgnoreCase(chunk.compression_codec, "uncompressed") or
        std.ascii.eqlIgnoreCase(chunk.compression_codec, "none"))
    {
        return .uncompressed;
    }
    if (std.ascii.eqlIgnoreCase(chunk.compression_codec, "snappy")) return .snappy;
    if (std.ascii.eqlIgnoreCase(chunk.compression_codec, "gzip")) return .gzip;
    if (std.ascii.eqlIgnoreCase(chunk.compression_codec, "zstd")) return .zstd;
    return error.UnsupportedParquetPage;
}

fn appendField(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, previous: *i16, id: i16, field_type: enum(u4) {
    stop = 0,
    boolean_true = 1,
    boolean_false = 2,
    byte = 3,
    i16 = 4,
    i32 = 5,
    i64 = 6,
    double = 7,
    binary = 8,
    list = 9,
    set = 10,
    map = 11,
    struct_ = 12,
}) !void {
    const delta = id - previous.*;
    if (delta > 0 and delta <= 15) {
        try out.append(alloc, (@as(u8, @intCast(delta)) << 4) | @as(u8, @backingInt(field_type)));
    } else {
        try out.append(alloc, @backingInt(field_type));
        try appendI16(out, alloc, id);
    }
    previous.* = id;
}

fn appendStop(out: *std.ArrayListUnmanaged(u8), alloc: Allocator) !void {
    try out.append(alloc, 0);
}

fn appendI16(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, value: i16) !void {
    try appendZigzag(out, alloc, value);
}

fn appendI32(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, value: i32) !void {
    try appendZigzag(out, alloc, value);
}

fn appendI64(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, value: i64) !void {
    try appendZigzag(out, alloc, value);
}

fn appendZigzag(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, value: anytype) !void {
    const Int = @TypeOf(value);
    const Unsigned = @Int(.unsigned, @bitSizeOf(Int));
    const encoded: Unsigned = @bitCast((value << 1) ^ (value >> (@bitSizeOf(Int) - 1)));
    try appendVarint(out, alloc, encoded);
}

fn appendVarint(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, value: anytype) !void {
    var remaining: u64 = @intCast(value);
    while (remaining >= 0x80) {
        try out.append(alloc, @as(u8, @intCast(remaining & 0x7f)) | 0x80);
        remaining >>= 7;
    }
    try out.append(alloc, @intCast(remaining));
}

fn appendListHeader(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, elem_type: enum(u4) {
    stop = 0,
    boolean_true = 1,
    boolean_false = 2,
    byte = 3,
    i16 = 4,
    i32 = 5,
    i64 = 6,
    double = 7,
    binary = 8,
    list = 9,
    set = 10,
    map = 11,
    struct_ = 12,
}, len: usize) !void {
    if (len < 15) {
        try out.append(alloc, (@as(u8, @intCast(len)) << 4) | @as(u8, @backingInt(elem_type)));
    } else {
        try out.append(alloc, 0xf0 | @as(u8, @backingInt(elem_type)));
        try appendVarint(out, alloc, len);
    }
}

fn appendBinary(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, bytes: []const u8) !void {
    try appendVarint(out, alloc, bytes.len);
    try out.appendSlice(alloc, bytes);
}

fn appendPlainI64DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i64) !void {
    const byte_len: usize = values.len * 8;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

const TestInt96Timestamp = struct {
    nanos_of_day: u64,
    julian_day: u32,
};

fn appendPlainInt96TimestampDataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const TestInt96Timestamp) !void {
    const byte_len: usize = values.len * 12;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    for (values) |value| {
        var buf: [12]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], value.nanos_of_day, .little);
        std.mem.writeInt(u32, buf[8..12], value.julian_day, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainF64DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const f64) !void {
    const byte_len: usize = values.len * 8;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainF32DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const f32) !void {
    const byte_len: usize = values.len * 4;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    for (values) |value| {
        var buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainI32DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i32) !void {
    const byte_len: usize = values.len * 4;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    for (values) |value| {
        var buf: [4]u8 = undefined;
        std.mem.writeInt(i32, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainBoolDataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const bool) !void {
    const byte_len: usize = (values.len + 7) / 8;
    try appendPlainI64DataPageHeader(out, alloc, values.len, byte_len, byte_len);

    var packed_bool_bytes = try alloc.alloc(u8, byte_len);
    defer alloc.free(packed_bool_bytes);
    @memset(packed_bool_bytes, 0);
    for (values, 0..) |value, idx| {
        if (value) packed_bool_bytes[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_bool_bytes);
}

fn appendSnappyPlainI64DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i64) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, value, .little);
        try payload.appendSlice(alloc, &buf);
    }

    const compressed = try snappy.encode(alloc, payload.items);
    defer alloc.free(compressed);
    try appendPlainI64DataPageHeader(out, alloc, values.len, payload.items.len, compressed.len);
    try out.appendSlice(alloc, compressed);
}

fn appendGzipPlainI64DataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i64) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, value, .little);
        try payload.appendSlice(alloc, &buf);
    }

    var out_buf: [256]u8 = undefined;
    var writer: std.Io.Writer = .fixed(&out_buf);
    var hist: [std.compress.flate.max_window_len]u8 = undefined;
    var compressor = try std.compress.flate.Compress.init(&writer, hist[0..], .gzip, .default);
    try compressor.writer.writeAll(payload.items);
    try compressor.finish();
    const compressed = writer.buffered();
    try appendPlainI64DataPageHeader(out, alloc, values.len, payload.items.len, compressed.len);
    try out.appendSlice(alloc, compressed);
}

fn appendZstdPlainI64FixtureDataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator) !void {
    const uncompressed_len = 24;
    const compressed = [_]u8{
        0x28, 0xb5, 0x2f, 0xfd, 0x04, 0x58, 0xa5, 0x00, 0x00, 0x60, 0x01, 0x00,
        0x02, 0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00,
        0x60, 0xe0, 0x01, 0x60, 0x01, 0xfa, 0xcd, 0xc0, 0xe5,
    };
    try appendPlainI64DataPageHeader(out, alloc, 3, uncompressed_len, compressed.len);
    try out.appendSlice(alloc, &compressed);
}

fn appendPlainByteArrayDataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    for (values) |value| {
        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, @intCast(value.len), .little);
        try payload.appendSlice(alloc, &len_buf);
        try payload.appendSlice(alloc, value);
    }
    try appendPlainI64DataPageHeader(out, alloc, values.len, payload.items.len, payload.items.len);
    try out.appendSlice(alloc, payload.items);
}

fn appendPlainFixedLenByteArrayDataPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    const type_length = if (values.len == 0) 0 else values[0].len;
    if (type_length == 0) return error.InvalidParquetRowGroupBatch;
    for (values) |value| {
        if (value.len != type_length) return error.InvalidParquetRowGroupBatch;
        try payload.appendSlice(alloc, value);
    }
    try appendPlainI64DataPageHeader(out, alloc, values.len, payload.items.len, payload.items.len);
    try out.appendSlice(alloc, payload.items);
}

fn appendPlainI64DataPageHeader(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    value_count: usize,
    uncompressed_byte_len: usize,
    compressed_byte_len: usize,
) !void {
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, @intCast(uncompressed_byte_len));
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(compressed_byte_len));
    try appendField(out, alloc, &page_prev, 5, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(value_count));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 3);
    try appendStop(out, alloc);
    try appendStop(out, alloc);
}

fn appendPlainI64DictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i64) !void {
    const byte_len: i32 = @intCast(values.len * 8);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainF64DictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const f64) !void {
    const byte_len: i32 = @intCast(values.len * 8);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    for (values) |value| {
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainF32DictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const f32) !void {
    const byte_len: i32 = @intCast(values.len * 4);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    for (values) |value| {
        var buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainI32DictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const i32) !void {
    const byte_len: i32 = @intCast(values.len * 4);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    for (values) |value| {
        var buf: [4]u8 = undefined;
        std.mem.writeInt(i32, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendPlainByteArrayDictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    for (values) |value| {
        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, @intCast(value.len), .little);
        try payload.appendSlice(alloc, &len_buf);
        try payload.appendSlice(alloc, value);
    }

    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, @intCast(payload.items.len));
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(payload.items.len));
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try out.appendSlice(alloc, payload.items);
}

fn appendPlainFixedLenByteArrayDictionaryPage(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    var payload = std.ArrayListUnmanaged(u8).empty;
    defer payload.deinit(alloc);
    const type_length = if (values.len == 0) 0 else values[0].len;
    if (type_length == 0) return error.InvalidParquetRowGroupBatch;
    for (values) |value| {
        if (value.len != type_length) return error.InvalidParquetRowGroupBatch;
        try payload.appendSlice(alloc, value);
    }

    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 2);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, @intCast(payload.items.len));
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(payload.items.len));
    try appendField(out, alloc, &page_prev, 7, .struct_);

    var dictionary_prev: i16 = 0;
    try appendField(out, alloc, &dictionary_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &dictionary_prev, 2, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try out.appendSlice(alloc, payload.items);
}

fn appendDictionaryI64DataPage(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    value_count: usize,
    bit_width: u8,
    encoded_indexes: []const u8,
) !void {
    const byte_len: i32 = @intCast(1 + encoded_indexes.len);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 5, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(value_count));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, 8);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 3);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try out.append(alloc, bit_width);
    try out.appendSlice(alloc, encoded_indexes);
}

fn appendOptionalDictionaryI64DataPageV2(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    values: []const ?u8,
    bit_width: u8,
    encoded_indexes: []const u8,
) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + 1 + encoded_indexes.len);
    const null_count: i32 = @intCast(values.len - present_count);

    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 8);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    try out.append(alloc, bit_width);
    try out.appendSlice(alloc, encoded_indexes);
}

pub const TestPlainI64Column = struct {
    converted_type: ?i32 = null,
    decimal_precision: i32 = 0,
    decimal_scale: i32 = 0,

    column_id: []const u8,
    values: []const i64,
    field_id: ?i32 = null,
    write_statistics: bool = false,
    page_rows: usize = std.math.maxInt(usize),
};

pub const TestPlainByteArrayColumn = struct {
    field_id: ?i32 = null,
    converted_type: ?i32 = null,
    decimal_precision: i32 = 0,
    decimal_scale: i32 = 0,

    column_id: []const u8,
    values: []const []const u8,
};

const TestColumnFooter = struct {
    converted_type: ?i32 = null,
    decimal_precision: i32 = 0,
    decimal_scale: i32 = 0,

    column_id: []const u8,
    column_offset: usize,
    compressed_len: usize,
    uncompressed_len: usize,
    physical_type: i32 = 2,
    encoding: i32 = 0,
    compression_codec: i32 = 0,
    field_id: ?i32 = null,
    min_i64: ?i64 = null,
    max_i64: ?i64 = null,
};

fn appendSingleColumnFooterMetadata(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    column_id: []const u8,
    row_count: usize,
    column_offset: usize,
    compressed_len: usize,
    uncompressed_len: usize,
    encoding: i32,
    compression_codec: i32,
) !void {
    const columns = [_]TestColumnFooter{.{
        .column_id = column_id,
        .column_offset = column_offset,
        .compressed_len = compressed_len,
        .uncompressed_len = uncompressed_len,
        .encoding = encoding,
        .compression_codec = compression_codec,
    }};
    return try appendPlainI64FooterMetadata(out, alloc, row_count, &columns);
}

fn appendSingleColumnFooterMetadataWithFieldId(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    column_id: []const u8,
    row_count: usize,
    column_offset: usize,
    compressed_len: usize,
    uncompressed_len: usize,
    encoding: i32,
    compression_codec: i32,
    field_id: i32,
) !void {
    const columns = [_]TestColumnFooter{.{
        .column_id = column_id,
        .column_offset = column_offset,
        .compressed_len = compressed_len,
        .uncompressed_len = uncompressed_len,
        .encoding = encoding,
        .compression_codec = compression_codec,
        .field_id = field_id,
    }};
    return try appendPlainI64FooterMetadata(out, alloc, row_count, &columns);
}

fn appendPlainI64FooterMetadata(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    row_count: usize,
    columns: []const TestColumnFooter,
) !void {
    if (row_count == 0 or columns.len == 0) return error.InvalidParquetRowGroupBatch;
    var total_byte_len: usize = 0;
    for (columns) |column| {
        if (column.column_id.len == 0 or column.compressed_len == 0 or column.uncompressed_len == 0) return error.InvalidParquetRowGroupBatch;
        total_byte_len += column.uncompressed_len;
    }

    var file_prev: i16 = 0;
    try appendField(out, alloc, &file_prev, 1, .i32);
    try appendI32(out, alloc, 1);
    if (footerSchemaHasFieldIds(columns)) {
        try appendField(out, alloc, &file_prev, 2, .list);
        try appendListHeader(out, alloc, .struct_, columns.len + 1);

        var root_prev: i16 = 0;
        try appendField(out, alloc, &root_prev, 4, .binary);
        try appendBinary(out, alloc, "schema");
        try appendField(out, alloc, &root_prev, 5, .i32);
        try appendI32(out, alloc, @intCast(columns.len));
        try appendStop(out, alloc);

        for (columns) |column| {
            var leaf_prev: i16 = 0;
            try appendField(out, alloc, &leaf_prev, 1, .i32);
            try appendI32(out, alloc, column.physical_type);
            try appendField(out, alloc, &leaf_prev, 3, .i32);
            try appendI32(out, alloc, 0);
            try appendField(out, alloc, &leaf_prev, 4, .binary);
            try appendBinary(out, alloc, column.column_id);
            if (column.converted_type) |converted| {
                try appendField(out, alloc, &leaf_prev, 6, .i32);
                try appendI32(out, alloc, converted);
                if (converted == 5) {
                    try appendField(out, alloc, &leaf_prev, 7, .i32);
                    try appendI32(out, alloc, column.decimal_scale);
                    try appendField(out, alloc, &leaf_prev, 8, .i32);
                    try appendI32(out, alloc, column.decimal_precision);
                }
            }
            if (column.field_id) |field_id| {
                try appendField(out, alloc, &leaf_prev, 9, .i32);
                try appendI32(out, alloc, field_id);
            }
            try appendStop(out, alloc);
        }
    }
    try appendField(out, alloc, &file_prev, 3, .i64);
    try appendI64(out, alloc, @intCast(row_count));
    try appendField(out, alloc, &file_prev, 4, .list);
    try appendListHeader(out, alloc, .struct_, 1);

    var rg_prev: i16 = 0;
    try appendField(out, alloc, &rg_prev, 1, .list);
    try appendListHeader(out, alloc, .struct_, columns.len);
    for (columns) |column| {
        try appendColumnFooterMetadata(out, alloc, column);
    }
    try appendField(out, alloc, &rg_prev, 2, .i64);
    try appendI64(out, alloc, @intCast(total_byte_len));
    try appendField(out, alloc, &rg_prev, 3, .i64);
    try appendI64(out, alloc, @intCast(row_count));
    try appendField(out, alloc, &rg_prev, 5, .i64);
    try appendI64(out, alloc, @intCast(columns[0].column_offset));
    try appendStop(out, alloc);

    try appendStop(out, alloc);
}

fn footerSchemaHasFieldIds(columns: []const TestColumnFooter) bool {
    for (columns) |column| {
        if (column.field_id != null or column.converted_type != null) return true;
    }
    return false;
}

fn appendColumnFooterMetadata(
    out: *std.ArrayListUnmanaged(u8),
    alloc: Allocator,
    column: TestColumnFooter,
) !void {
    var chunk_prev: i16 = 0;
    try appendField(out, alloc, &chunk_prev, 2, .i64);
    try appendI64(out, alloc, @intCast(column.column_offset));
    try appendField(out, alloc, &chunk_prev, 3, .struct_);

    var meta_prev: i16 = 0;
    try appendField(out, alloc, &meta_prev, 1, .i32);
    try appendI32(out, alloc, column.physical_type);
    try appendField(out, alloc, &meta_prev, 2, .list);
    try appendListHeader(out, alloc, .i32, 1);
    try appendI32(out, alloc, column.encoding);
    try appendField(out, alloc, &meta_prev, 3, .list);
    try appendListHeader(out, alloc, .binary, 1);
    try appendBinary(out, alloc, column.column_id);
    try appendField(out, alloc, &meta_prev, 4, .i32);
    try appendI32(out, alloc, column.compression_codec);
    try appendField(out, alloc, &meta_prev, 6, .i64);
    try appendI64(out, alloc, @intCast(column.uncompressed_len));
    try appendField(out, alloc, &meta_prev, 7, .i64);
    try appendI64(out, alloc, @intCast(column.compressed_len));
    try appendField(out, alloc, &meta_prev, 9, .i64);
    try appendI64(out, alloc, @intCast(column.column_offset));
    if (column.min_i64) |min| {
        try appendField(out, alloc, &meta_prev, 12, .struct_);
        var stats_prev: i16 = 0;
        var encoded: [8]u8 = undefined;
        try appendField(out, alloc, &stats_prev, 5, .binary);
        std.mem.writeInt(i64, &encoded, column.max_i64.?, .little);
        try appendBinary(out, alloc, &encoded);
        try appendField(out, alloc, &stats_prev, 6, .binary);
        std.mem.writeInt(i64, &encoded, min, .little);
        try appendBinary(out, alloc, &encoded);
        try appendStop(out, alloc);
    }
    try appendStop(out, alloc);

    try appendStop(out, alloc);
}

fn appendParquetTrailer(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, metadata_len: usize) !void {
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(metadata_len), .little);
    try out.appendSlice(alloc, &len_buf);
    try out.appendSlice(alloc, "PAR1");
}

pub fn buildTestSingleColumnPlainI64ParquetObjectAlloc(alloc: Allocator, column_id: []const u8, values: []const i64) ![]u8 {
    const columns = [_]TestPlainI64Column{.{ .column_id = column_id, .values = values }};
    return try buildTestPlainI64ParquetObjectAlloc(alloc, &columns);
}

pub fn buildTestPlainI64ParquetObjectAlloc(alloc: Allocator, columns: []const TestPlainI64Column) ![]u8 {
    if (columns.len == 0) return error.InvalidParquetRowGroupBatch;
    const row_count = columns[0].values.len;
    if (row_count == 0) return error.InvalidParquetRowGroupBatch;
    for (columns) |column| {
        if (column.column_id.len == 0 or column.values.len != row_count) return error.InvalidParquetRowGroupBatch;
    }

    const chunks = try alloc.alloc(std.ArrayListUnmanaged(u8), columns.len);
    defer alloc.free(chunks);
    @memset(chunks, .empty);
    var initialized_chunks: usize = 0;
    defer {
        for (chunks[0..initialized_chunks]) |*chunk| chunk.deinit(alloc);
    }
    for (columns, 0..) |column, idx| {
        initialized_chunks += 1;
        if (column.page_rows == 0) return error.InvalidParquetRowGroupBatch;
        var first: usize = 0;
        while (first < column.values.len) {
            const count = @min(column.page_rows, column.values.len - first);
            try appendPlainI64DataPage(&chunks[idx], alloc, column.values[first..][0..count]);
            first += count;
        }
    }

    const footers = try alloc.alloc(TestColumnFooter, columns.len);
    defer alloc.free(footers);

    var object = std.ArrayListUnmanaged(u8).empty;
    errdefer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, 100);
    for (columns, chunks, 0..) |column, chunk, idx| {
        footers[idx] = .{
            .column_id = column.column_id,
            .column_offset = object.items.len,
            .compressed_len = chunk.items.len,
            .uncompressed_len = chunk.items.len,
            .field_id = column.field_id,
            .converted_type = column.converted_type,
            .decimal_precision = column.decimal_precision,
            .decimal_scale = column.decimal_scale,
            .min_i64 = if (column.write_statistics) std.mem.min(i64, column.values) else null,
            .max_i64 = if (column.write_statistics) std.mem.max(i64, column.values) else null,
        };
        try object.appendSlice(alloc, chunk.items);
    }
    const metadata_start = object.items.len;
    try appendPlainI64FooterMetadata(&object, alloc, row_count, footers);
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);
    return try object.toOwnedSlice(alloc);
}

pub fn buildTestPlainI64AndByteArrayParquetObjectAlloc(
    alloc: Allocator,
    i64_columns: []const TestPlainI64Column,
    byte_array_columns: []const TestPlainByteArrayColumn,
) ![]u8 {
    if (i64_columns.len == 0 and byte_array_columns.len == 0) return error.InvalidParquetRowGroupBatch;
    const row_count = if (i64_columns.len != 0) i64_columns[0].values.len else byte_array_columns[0].values.len;
    if (row_count == 0) return error.InvalidParquetRowGroupBatch;
    for (i64_columns) |column| {
        if (column.column_id.len == 0 or column.values.len != row_count) return error.InvalidParquetRowGroupBatch;
    }
    for (byte_array_columns) |column| {
        if (column.column_id.len == 0 or column.values.len != row_count) return error.InvalidParquetRowGroupBatch;
    }

    const column_count = i64_columns.len + byte_array_columns.len;
    const chunks = try alloc.alloc(std.ArrayListUnmanaged(u8), column_count);
    defer alloc.free(chunks);
    @memset(chunks, .empty);
    var initialized_chunks: usize = 0;
    defer {
        for (chunks[0..initialized_chunks]) |*chunk| chunk.deinit(alloc);
    }
    for (i64_columns, 0..) |column, idx| {
        try appendPlainI64DataPage(&chunks[idx], alloc, column.values);
        initialized_chunks += 1;
    }
    for (byte_array_columns, 0..) |column, idx| {
        try appendPlainByteArrayDataPage(&chunks[i64_columns.len + idx], alloc, column.values);
        initialized_chunks += 1;
    }

    const footers = try alloc.alloc(TestColumnFooter, column_count);
    defer alloc.free(footers);

    var object = std.ArrayListUnmanaged(u8).empty;
    errdefer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, 100);
    for (i64_columns, chunks[0..i64_columns.len], 0..) |column, chunk, idx| {
        footers[idx] = .{
            .column_id = column.column_id,
            .column_offset = object.items.len,
            .compressed_len = chunk.items.len,
            .uncompressed_len = chunk.items.len,
            .physical_type = 2,
            .field_id = column.field_id,
            .converted_type = column.converted_type,
            .decimal_precision = column.decimal_precision,
            .decimal_scale = column.decimal_scale,
        };
        try object.appendSlice(alloc, chunk.items);
    }
    for (byte_array_columns, chunks[i64_columns.len..], 0..) |column, chunk, idx| {
        footers[i64_columns.len + idx] = .{
            .column_id = column.column_id,
            .column_offset = object.items.len,
            .compressed_len = chunk.items.len,
            .uncompressed_len = chunk.items.len,
            .physical_type = 6,
            .field_id = column.field_id,
            .converted_type = column.converted_type,
            .decimal_precision = column.decimal_precision,
            .decimal_scale = column.decimal_scale,
        };
        try object.appendSlice(alloc, chunk.items);
    }
    const metadata_start = object.items.len;
    try appendPlainI64FooterMetadata(&object, alloc, row_count, footers);
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);
    return try object.toOwnedSlice(alloc);
}

fn appendOptionalPlainI64DataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?i64) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_count * 8);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var buf: [8]u8 = undefined;
        std.mem.writeInt(i64, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendOptionalPlainInt96TimestampDataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?TestInt96Timestamp) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_count * 12);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var buf: [12]u8 = undefined;
        std.mem.writeInt(u64, buf[0..8], value.nanos_of_day, .little);
        std.mem.writeInt(u32, buf[8..12], value.julian_day, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendOptionalPlainF64DataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?f64) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_count * 8);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var buf: [8]u8 = undefined;
        std.mem.writeInt(u64, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendOptionalPlainF32DataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?f32) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_count * 4);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &buf, @bitCast(value), .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendOptionalPlainI32DataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?i32) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_count * 4);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var buf: [4]u8 = undefined;
        std.mem.writeInt(i32, &buf, value, .little);
        try out.appendSlice(alloc, &buf);
    }
}

fn appendOptionalPlainBoolDataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?bool) !void {
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe != null) present_count += 1;
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const value_bytes = (present_count + 7) / 8;
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + value_bytes);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);

    var packed_values = try alloc.alloc(u8, value_bytes);
    defer alloc.free(packed_values);
    @memset(packed_values, 0);
    var present_idx: usize = 0;
    for (values) |maybe| {
        const value = maybe orelse continue;
        if (value) packed_values[present_idx / 8] |= @as(u8, 1) << @intCast(present_idx % 8);
        present_idx += 1;
    }
    try out.appendSlice(alloc, packed_values);
}

fn appendOptionalPlainByteArrayDataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?[]const u8) !void {
    var present_byte_len: usize = 0;
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe) |value| {
            present_count += 1;
            present_byte_len += 4 + value.len;
        }
    }
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_byte_len);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        var len_buf: [4]u8 = undefined;
        std.mem.writeInt(u32, &len_buf, @intCast(value.len), .little);
        try out.appendSlice(alloc, &len_buf);
        try out.appendSlice(alloc, value);
    }
}

fn appendOptionalPlainFixedLenByteArrayDataPageV2(out: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const ?[]const u8) !void {
    var type_length: usize = 0;
    var present_count: usize = 0;
    for (values) |maybe| {
        if (maybe) |value| {
            if (type_length == 0) type_length = value.len;
            if (value.len == 0 or value.len != type_length) return error.InvalidParquetRowGroupBatch;
            present_count += 1;
        }
    }
    if (type_length == 0) return error.InvalidParquetRowGroupBatch;
    const level_group_count = (values.len + 7) / 8;
    const definition_level_bytes: i32 = @intCast(1 + level_group_count);
    const present_byte_len = present_count * type_length;
    const byte_len: i32 = @intCast(@as(usize, @intCast(definition_level_bytes)) + present_byte_len);
    const null_count: i32 = @intCast(values.len - present_count);
    var page_prev: i16 = 0;
    try appendField(out, alloc, &page_prev, 1, .i32);
    try appendI32(out, alloc, 3);
    try appendField(out, alloc, &page_prev, 2, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 3, .i32);
    try appendI32(out, alloc, byte_len);
    try appendField(out, alloc, &page_prev, 8, .struct_);

    var data_prev: i16 = 0;
    try appendField(out, alloc, &data_prev, 1, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 2, .i32);
    try appendI32(out, alloc, null_count);
    try appendField(out, alloc, &data_prev, 3, .i32);
    try appendI32(out, alloc, @intCast(values.len));
    try appendField(out, alloc, &data_prev, 4, .i32);
    try appendI32(out, alloc, 0);
    try appendField(out, alloc, &data_prev, 5, .i32);
    try appendI32(out, alloc, definition_level_bytes);
    try appendField(out, alloc, &data_prev, 6, .i32);
    try appendI32(out, alloc, 0);
    try appendStop(out, alloc);
    try appendStop(out, alloc);

    try appendVarint(out, alloc, (@as(u64, @intCast(level_group_count)) << 1) | 1);
    var packed_levels = try alloc.alloc(u8, level_group_count);
    defer alloc.free(packed_levels);
    @memset(packed_levels, 0);
    for (values, 0..) |maybe, idx| {
        if (maybe != null) packed_levels[idx / 8] |= @as(u8, 1) << @intCast(idx % 8);
    }
    try out.appendSlice(alloc, packed_levels);
    for (values) |maybe| {
        const value = maybe orelse continue;
        try out.appendSlice(alloc, value);
    }
}

test "parquet row group batch assembles decoded i64 columns with external row refs" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 96,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 96,
                .uncompressed_len = 96,
                .encoding = try alloc.dupe(u8, "plain"),
            }}),
        }}),
    };
    try inventory.validate();

    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{ 10, 20 });
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{30});

    var owned = try buildRequiredPlainI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{.{
        .column_id = "amount",
        .bytes = chunk.items,
    }});
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 3), owned.batch.rowCount());
    try std.testing.expectEqualStrings("amount", owned.batch.columns[0].name);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20, 30 }, owned.batch.columns[0].values.i64);
    const first_ref = owned.batch.rowRef(0).external;
    try std.testing.expectEqualStrings("events", first_ref.source_id);
    try std.testing.expectEqualStrings("sha256:objects", first_ref.snapshot_id);
    try std.testing.expectEqualStrings("part-a.parquet", first_ref.file_id);
    try std.testing.expectEqual(@as(u32, 0), first_ref.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 0), first_ref.row_ordinal);
}

test "parquet row group batch assembles optional i64 columns with null bitmap" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 96,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 96,
                .uncompressed_len = 96,
                .encoding = try alloc.dupe(u8, "plain"),
            }}),
        }}),
    };
    try inventory.validate();

    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendOptionalPlainI64DataPageV2(&chunk, alloc, &[_]?i64{ 10, null, 30 });

    var owned = try buildOptionalPlainI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{.{
        .column_id = "amount",
        .bytes = chunk.items,
    }});
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 3), owned.batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 0, 30 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[0].nulls.bytes);
    try std.testing.expect(!owned.batch.columns[0].nulls.isNull(0));
    try std.testing.expect(owned.batch.columns[0].nulls.isNull(1));
    try std.testing.expect(!owned.batch.columns[0].nulls.isNull(2));
    const null_ref = owned.batch.rowRef(1).external;
    try std.testing.expectEqualStrings("part-a.parquet", null_ref.file_id);
    try std.testing.expectEqual(@as(u64, 1), null_ref.row_ordinal);
}

test "parquet row group batch assembles dictionary i64 columns" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 4,
            .file_offset = 100,
            .total_byte_len = 96,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 96,
                .uncompressed_len = 96,
                .encoding = try alloc.dupe(u8, "rle_dictionary"),
            }}),
        }}),
    };
    try inventory.validate();

    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&chunk, alloc, &[_]i64{ 11, 22, 33 });
    try appendDictionaryI64DataPage(&chunk, alloc, 4, 2, &[_]u8{ 3, 0b10000100, 0 });

    var owned = try buildDictionaryPlainI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{.{
        .column_id = "amount",
        .bytes = chunk.items,
    }});
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 4), owned.batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 11, 22, 11, 33 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqual(@as(usize, 0), owned.batch.columns[0].nulls.bytes.len);
    const row_ref = owned.batch.rowRef(3).external;
    try std.testing.expectEqualStrings("part-a.parquet", row_ref.file_id);
    try std.testing.expectEqual(@as(u64, 3), row_ref.row_ordinal);
}

test "parquet row group batch assembles optional dictionary i64 columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 4,
            .file_offset = 100,
            .total_byte_len = 96,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 96,
                .uncompressed_len = 96,
                .encoding = try alloc.dupe(u8, "rle_dictionary"),
                .physical_type = try alloc.dupe(u8, "int64"),
                .nullable = true,
            }}),
        }}),
    };
    try inventory.validate();

    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&chunk, alloc, &[_]i64{ 11, 22, 33 });
    try appendOptionalDictionaryI64DataPageV2(&chunk, alloc, &[_]?u8{ 0, null, 2, 1 }, 2, &[_]u8{ 3, 0b00011000, 0 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{.{
        .column_id = "amount",
        .bytes = chunk.items,
    }});
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 4), owned.batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 11, 0, 33, 22 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0, 0 }, owned.batch.columns[0].nulls.bytes);
    try std.testing.expect(!owned.batch.columns[0].nulls.isNull(0));
    try std.testing.expect(owned.batch.columns[0].nulls.isNull(1));
    try std.testing.expect(!owned.batch.columns[0].nulls.isNull(2));
    try std.testing.expect(!owned.batch.columns[0].nulls.isNull(3));
}

test "parquet row group batch dispatches supported i64 encodings from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 4,
            .file_offset = 100,
            .total_byte_len = 256,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30, 40 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&tenant_chunk, alloc, &[_]i64{ 7, 8 });
    try appendDictionaryI64DataPage(&tenant_chunk, alloc, 4, 1, &[_]u8{ 3, 0b00001010 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 4), owned.batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20, 30, 40 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 7, 8, 7, 8 }, owned.batch.columns[1].values.i64);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "amount", "tenant" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);

    inventory.files[0].row_groups[0].column_chunks[1].encoding[0] = 'd';
    try std.testing.expectError(error.UnsupportedParquetPage, planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{"tenant"}));
    try std.testing.expectError(error.UnsupportedParquetPage, buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    }));
}

test "parquet row group batch dispatches required byte array columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 256,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainByteArrayDataPage(&tenant_chunk, alloc, &[_][]const u8{ "t1", "t2", "t2" });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 3), owned.batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20, 30 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualStrings("t1", owned.batch.columns[1].values.bytes[0]);
    try std.testing.expectEqualStrings("t2", owned.batch.columns[1].values.bytes[1]);

    const projection = [_][]const u8{"amount"};
    const chunks = [_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    };
    const row_groups = [_]RowGroupInput{.{
        .file_id = "part-a.parquet",
        .row_group_ordinal = 0,
        .chunks = &chunks,
    }};
    var source = try RowGroupSource.init(inventory, &row_groups);
    defer source.deinit(alloc);

    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "tenant",
            .op = .eq_bytes,
            .bytes_value = "t2",
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(@as(u32, 0), result.rows[0].row_ref.external.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].find("amount").?.value.?.i64);

    inventory.files[0].row_groups[0].column_chunks[1].encoding[0] = 'd';
    try std.testing.expectError(error.UnsupportedParquetPage, planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{"tenant"}));
}

test "parquet row group batch dispatches int32 columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 256,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int32"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "rank"),
                    .file_offset = 164,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "int32"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI32DataPage(&amount_chunk, alloc, &[_]i32{ 10, 20, 30 });
    var rank_chunk = std.ArrayListUnmanaged(u8).empty;
    defer rank_chunk.deinit(alloc);
    try appendPlainI32DictionaryPage(&rank_chunk, alloc, &[_]i32{ 1, 2 });
    try appendDictionaryI64DataPage(&rank_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "rank", .bytes = rank_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20, 30 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1, 2, 2 }, owned.batch.columns[1].values.i64);

    const projection = [_][]const u8{"amount"};
    const chunks = [_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "rank", .bytes = rank_chunk.items },
    };
    const row_groups = [_]RowGroupInput{.{
        .file_id = "part-a.parquet",
        .row_group_ordinal = 0,
        .chunks = &chunks,
    }};
    var source = try RowGroupSource.init(inventory, &row_groups);
    defer source.deinit(alloc);

    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "rank",
            .op = .eq_i64,
            .i64_value = 2,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].find("amount").?.value.?.i64);
    try std.testing.expectEqual(@as(i64, 30), result.rows[1].find("amount").?.value.?.i64);
}

test "parquet row group batch dispatches nullable int32 and byte array columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 512,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "age"),
                    .file_offset = 100,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int32"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "rank"),
                    .file_offset = 164,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "int32"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "tag"),
                    .file_offset = 228,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = 324,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var age_chunk = std.ArrayListUnmanaged(u8).empty;
    defer age_chunk.deinit(alloc);
    try appendOptionalPlainI32DataPageV2(&age_chunk, alloc, &[_]?i32{ 10, null, 30 });

    var rank_chunk = std.ArrayListUnmanaged(u8).empty;
    defer rank_chunk.deinit(alloc);
    try appendPlainI32DictionaryPage(&rank_chunk, alloc, &[_]i32{ 1, 2 });
    try appendOptionalDictionaryI64DataPageV2(&rank_chunk, alloc, &[_]?u8{ 0, null, 1 }, 1, &[_]u8{ 3, 0b00000010 });

    var tag_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tag_chunk.deinit(alloc);
    try appendOptionalPlainByteArrayDataPageV2(&tag_chunk, alloc, &[_]?[]const u8{ "alpha", null, "omega" });

    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainByteArrayDictionaryPage(&tenant_chunk, alloc, &[_][]const u8{ "t1", "t2" });
    try appendOptionalDictionaryI64DataPageV2(&tenant_chunk, alloc, &[_]?u8{ 0, null, 1 }, 1, &[_]u8{ 3, 0b00000010 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "age", .bytes = age_chunk.items },
        .{ .column_id = "rank", .bytes = rank_chunk.items },
        .{ .column_id = "tag", .bytes = tag_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 0, 30 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[0].nulls.bytes);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1, 0, 2 }, owned.batch.columns[1].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualStrings("alpha", owned.batch.columns[2].values.bytes[0]);
    try std.testing.expectEqualStrings("", owned.batch.columns[2].values.bytes[1]);
    try std.testing.expectEqualStrings("omega", owned.batch.columns[2].values.bytes[2]);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[2].nulls.bytes);
    try std.testing.expectEqualStrings("t1", owned.batch.columns[3].values.bytes[0]);
    try std.testing.expectEqualStrings("", owned.batch.columns[3].values.bytes[1]);
    try std.testing.expectEqualStrings("t2", owned.batch.columns[3].values.bytes[2]);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[3].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "age", "rank", "tag", "tenant" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches double columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 384,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "score"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "double"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "ratio"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "double"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "weight"),
                    .file_offset = 292,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "double"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "confidence"),
                    .file_offset = 388,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "double"),
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var score_chunk = std.ArrayListUnmanaged(u8).empty;
    defer score_chunk.deinit(alloc);
    try appendPlainF64DataPage(&score_chunk, alloc, &[_]f64{ 1.5, 2.25, 3.75 });

    var ratio_chunk = std.ArrayListUnmanaged(u8).empty;
    defer ratio_chunk.deinit(alloc);
    try appendOptionalPlainF64DataPageV2(&ratio_chunk, alloc, &[_]?f64{ 0.5, null, 0.75 });

    var weight_chunk = std.ArrayListUnmanaged(u8).empty;
    defer weight_chunk.deinit(alloc);
    try appendPlainF64DictionaryPage(&weight_chunk, alloc, &[_]f64{ 1.25, 2.5 });
    try appendDictionaryI64DataPage(&weight_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var confidence_chunk = std.ArrayListUnmanaged(u8).empty;
    defer confidence_chunk.deinit(alloc);
    try appendPlainF64DictionaryPage(&confidence_chunk, alloc, &[_]f64{ 0.125, 0.5 });
    try appendOptionalDictionaryI64DataPageV2(&confidence_chunk, alloc, &[_]?u8{ 0, null, 1 }, 1, &[_]u8{ 3, 0b00000010 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "score", .bytes = score_chunk.items },
        .{ .column_id = "ratio", .bytes = ratio_chunk.items },
        .{ .column_id = "weight", .bytes = weight_chunk.items },
        .{ .column_id = "confidence", .bytes = confidence_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(f64, &[_]f64{ 1.5, 2.25, 3.75 }, owned.batch.columns[0].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 0.5, 0, 0.75 }, owned.batch.columns[1].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 1.25, 2.5, 2.5 }, owned.batch.columns[2].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 0.125, 0, 0.5 }, owned.batch.columns[3].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[3].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "score", "ratio", "weight", "confidence" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches float columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 384,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "score"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "float"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "ratio"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "float"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "weight"),
                    .file_offset = 292,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "float"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "confidence"),
                    .file_offset = 388,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "float"),
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var score_chunk = std.ArrayListUnmanaged(u8).empty;
    defer score_chunk.deinit(alloc);
    try appendPlainF32DataPage(&score_chunk, alloc, &[_]f32{ 1.25, 2.5, 3.75 });

    var ratio_chunk = std.ArrayListUnmanaged(u8).empty;
    defer ratio_chunk.deinit(alloc);
    try appendOptionalPlainF32DataPageV2(&ratio_chunk, alloc, &[_]?f32{ 0.5, null, 0.75 });

    var weight_chunk = std.ArrayListUnmanaged(u8).empty;
    defer weight_chunk.deinit(alloc);
    try appendPlainF32DictionaryPage(&weight_chunk, alloc, &[_]f32{ 1.25, 2.5 });
    try appendDictionaryI64DataPage(&weight_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var confidence_chunk = std.ArrayListUnmanaged(u8).empty;
    defer confidence_chunk.deinit(alloc);
    try appendPlainF32DictionaryPage(&confidence_chunk, alloc, &[_]f32{ 0.125, 0.5 });
    try appendOptionalDictionaryI64DataPageV2(&confidence_chunk, alloc, &[_]?u8{ 0, null, 1 }, 1, &[_]u8{ 3, 0b00000010 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "score", .bytes = score_chunk.items },
        .{ .column_id = "ratio", .bytes = ratio_chunk.items },
        .{ .column_id = "weight", .bytes = weight_chunk.items },
        .{ .column_id = "confidence", .bytes = confidence_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(f64, &[_]f64{ 1.25, 2.5, 3.75 }, owned.batch.columns[0].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 0.5, 0, 0.75 }, owned.batch.columns[1].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 1.25, 2.5, 2.5 }, owned.batch.columns[2].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 0.125, 0, 0.5 }, owned.batch.columns[3].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[3].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "score", "ratio", "weight", "confidence" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches boolean columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 192,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "active"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "boolean"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "flagged"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "boolean"),
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var active_chunk = std.ArrayListUnmanaged(u8).empty;
    defer active_chunk.deinit(alloc);
    try appendPlainBoolDataPage(&active_chunk, alloc, &[_]bool{ true, false, true });

    var flagged_chunk = std.ArrayListUnmanaged(u8).empty;
    defer flagged_chunk.deinit(alloc);
    try appendOptionalPlainBoolDataPageV2(&flagged_chunk, alloc, &[_]?bool{ false, null, true });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "active", .bytes = active_chunk.items },
        .{ .column_id = "flagged", .bytes = flagged_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(bool, &[_]bool{ true, false, true }, owned.batch.columns[0].values.bool);
    try std.testing.expectEqualSlices(bool, &[_]bool{ false, false, true }, owned.batch.columns[1].values.bool);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "active", "flagged" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches int96 timestamp columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 192,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "created_at"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int96"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "processed_at"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int96"),
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var created_chunk = std.ArrayListUnmanaged(u8).empty;
    defer created_chunk.deinit(alloc);
    try appendPlainInt96TimestampDataPage(&created_chunk, alloc, &[_]TestInt96Timestamp{
        .{ .nanos_of_day = 1_000_000_000, .julian_day = 2_440_588 },
        .{ .nanos_of_day = 2_000_000_000, .julian_day = 2_440_589 },
        .{ .nanos_of_day = 3_000_000_000, .julian_day = 2_440_590 },
    });

    var processed_chunk = std.ArrayListUnmanaged(u8).empty;
    defer processed_chunk.deinit(alloc);
    try appendOptionalPlainInt96TimestampDataPageV2(&processed_chunk, alloc, &[_]?TestInt96Timestamp{
        .{ .nanos_of_day = 4_000_000_000, .julian_day = 2_440_588 },
        null,
        .{ .nanos_of_day = 5_000_000_000, .julian_day = 2_440_589 },
    });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "created_at", .bytes = created_chunk.items },
        .{ .column_id = "processed_at", .bytes = processed_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1_000_000_000, 86_402_000_000_000, 172_803_000_000_000 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 4_000_000_000, 0, 86_405_000_000_000 }, owned.batch.columns[1].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "created_at", "processed_at" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches logical int64 timestamp columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 288,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "created_ms"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .logical_type = try alloc.dupe(u8, "timestamp_millis"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "processed_us"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .logical_type = try alloc.dupe(u8, "timestamp_micros"),
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "event_ns"),
                    .file_offset = 292,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .logical_type = try alloc.dupe(u8, "timestamp_nanos"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var created_chunk = std.ArrayListUnmanaged(u8).empty;
    defer created_chunk.deinit(alloc);
    try appendPlainI64DataPage(&created_chunk, alloc, &[_]i64{ 1, 2, 3 });

    var processed_chunk = std.ArrayListUnmanaged(u8).empty;
    defer processed_chunk.deinit(alloc);
    try appendOptionalPlainI64DataPageV2(&processed_chunk, alloc, &[_]?i64{ 4, null, 5 });

    var event_chunk = std.ArrayListUnmanaged(u8).empty;
    defer event_chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&event_chunk, alloc, &[_]i64{ 6, 7 });
    try appendDictionaryI64DataPage(&event_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "created_ms", .bytes = created_chunk.items },
        .{ .column_id = "processed_us", .bytes = processed_chunk.items },
        .{ .column_id = "event_ns", .bytes = event_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1_000_000, 2_000_000, 3_000_000 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 4_000, 0, 5_000 }, owned.batch.columns[1].values.i64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 6, 7, 7 }, owned.batch.columns[2].values.i64);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "created_ms", "processed_us", "event_ns" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches decimal columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 4096,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 480,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "price"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int32"),
                    .logical_type = try alloc.dupe(u8, "decimal"),
                    .decimal_precision = 9,
                    .decimal_scale = 2,
                },
                .{
                    .column_id = try alloc.dupe(u8, "discount"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .logical_type = try alloc.dupe(u8, "decimal"),
                    .decimal_precision = 12,
                    .decimal_scale = 3,
                    .nullable = true,
                },
                .{
                    .column_id = try alloc.dupe(u8, "tax"),
                    .file_offset = 292,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .logical_type = try alloc.dupe(u8, "decimal"),
                    .decimal_precision = 9,
                    .decimal_scale = 2,
                },
                .{
                    .column_id = try alloc.dupe(u8, "rebate"),
                    .file_offset = 388,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .logical_type = try alloc.dupe(u8, "decimal"),
                    .decimal_precision = 9,
                    .decimal_scale = 2,
                },
                .{
                    .column_id = try alloc.dupe(u8, "fee"),
                    .file_offset = 484,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "fixed_len_byte_array"),
                    .type_length = 4,
                    .logical_type = try alloc.dupe(u8, "decimal"),
                    .decimal_precision = 9,
                    .decimal_scale = 2,
                    .nullable = true,
                },
            }),
        }}),
    };
    try inventory.validate();

    var price_chunk = std.ArrayListUnmanaged(u8).empty;
    defer price_chunk.deinit(alloc);
    try appendPlainI32DataPage(&price_chunk, alloc, &[_]i32{ 1234, -250, 0 });

    var discount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer discount_chunk.deinit(alloc);
    try appendOptionalPlainI64DataPageV2(&discount_chunk, alloc, &[_]?i64{ 1250, null, -500 });

    var tax_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tax_chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&tax_chunk, alloc, &[_]i64{ 75, 125 });
    try appendDictionaryI64DataPage(&tax_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var rebate_chunk = std.ArrayListUnmanaged(u8).empty;
    defer rebate_chunk.deinit(alloc);
    try appendPlainByteArrayDataPage(&rebate_chunk, alloc, &[_][]const u8{
        &[_]u8{ 0x04, 0xd2 },
        &[_]u8{ 0xff, 0x06 },
        &[_]u8{0x00},
    });

    var fee_chunk = std.ArrayListUnmanaged(u8).empty;
    defer fee_chunk.deinit(alloc);
    try appendOptionalPlainFixedLenByteArrayDataPageV2(&fee_chunk, alloc, &[_]?[]const u8{
        &[_]u8{ 0x00, 0x00, 0x04, 0xd2 },
        null,
        &[_]u8{ 0xff, 0xff, 0xff, 0x06 },
    });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "price", .bytes = price_chunk.items },
        .{ .column_id = "discount", .bytes = discount_chunk.items },
        .{ .column_id = "tax", .bytes = tax_chunk.items },
        .{ .column_id = "rebate", .bytes = rebate_chunk.items },
        .{ .column_id = "fee", .bytes = fee_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(f64, &[_]f64{ 12.34, -2.5, 0 }, owned.batch.columns[0].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 1.25, 0, -0.5 }, owned.batch.columns[1].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 0.75, 1.25, 1.25 }, owned.batch.columns[2].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 12.34, -2.5, 0 }, owned.batch.columns[3].values.f64);
    try std.testing.expectEqualSlices(f64, &[_]f64{ 12.34, 0, -2.5 }, owned.batch.columns[4].values.f64);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0, 1, 0 }, owned.batch.columns[4].nulls.bytes);

    var exact = try buildSupportedI64RowGroupBatchAllocWithLimits(alloc, inventory, "part-a.parquet", 0, &.{
        .{ .column_id = "price", .bytes = price_chunk.items },
        .{ .column_id = "discount", .bytes = discount_chunk.items },
        .{ .column_id = "tax", .bytes = tax_chunk.items },
        .{ .column_id = "rebate", .bytes = rebate_chunk.items },
        .{ .column_id = "fee", .bytes = fee_chunk.items },
    }, .{ .decimal_representation = .exact_string });
    defer exact.deinit(alloc);
    try std.testing.expectEqualStrings("12.34", exact.batch.columns[0].values.bytes[0]);
    try std.testing.expectEqualStrings("-2.50", exact.batch.columns[0].values.bytes[1]);
    try std.testing.expectEqualStrings("1.250", exact.batch.columns[1].values.bytes[0]);
    try std.testing.expectEqualStrings("0.75", exact.batch.columns[2].values.bytes[0]);
    try std.testing.expectEqualStrings("12.34", exact.batch.columns[3].values.bytes[0]);
    try std.testing.expectEqualStrings("-2.50", exact.batch.columns[4].values.bytes[2]);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 0 }, exact.batch.columns[1].nulls.bytes);
    try std.testing.expectEqualSlices(u8, &.{ 0, 1, 0 }, exact.batch.columns[4].nulls.bytes);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "price", "discount", "tax", "rebate", "fee" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
}

test "parquet row group batch dispatches dictionary byte array columns from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 256,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainByteArrayDictionaryPage(&tenant_chunk, alloc, &[_][]const u8{ "t1", "t2" });
    try appendDictionaryI64DataPage(&tenant_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqual(@as(usize, 3), owned.batch.rowCount());
    try std.testing.expectEqualStrings("t1", owned.batch.columns[1].values.bytes[0]);
    try std.testing.expectEqualStrings("t2", owned.batch.columns[1].values.bytes[1]);
    try std.testing.expectEqualStrings("t2", owned.batch.columns[1].values.bytes[2]);

    const projection = [_][]const u8{"amount"};
    const chunks = [_]ColumnChunkInput{
        .{ .column_id = "amount", .bytes = amount_chunk.items },
        .{ .column_id = "tenant", .bytes = tenant_chunk.items },
    };
    const row_groups = [_]RowGroupInput{.{
        .file_id = "part-a.parquet",
        .row_group_ordinal = 0,
        .chunks = &chunks,
    }};
    var source = try RowGroupSource.init(inventory, &row_groups);
    defer source.deinit(alloc);

    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "tenant",
            .op = .eq_bytes,
            .bytes_value = "t2",
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].find("amount").?.value.?.i64);
    try std.testing.expectEqual(@as(i64, 30), result.rows[1].find("amount").?.value.?.i64);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
    try std.testing.expectEqual(@as(u64, 2), result.rows[1].row_ref.external.row_ordinal);
}

test "parquet row group batch dispatches supported compression from inventory" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = 100,
            .total_byte_len = 96,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .compression_codec = try alloc.dupe(u8, "snappy"),
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "count"),
                    .file_offset = 196,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .compression_codec = try alloc.dupe(u8, "gzip"),
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "zcount"),
                    .file_offset = 292,
                    .compressed_len = 96,
                    .uncompressed_len = 96,
                    .compression_codec = try alloc.dupe(u8, "zstd"),
                    .encoding = try alloc.dupe(u8, "plain"),
                },
            }),
        }}),
    };
    try inventory.validate();

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendSnappyPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30 });
    var count_chunk = std.ArrayListUnmanaged(u8).empty;
    defer count_chunk.deinit(alloc);
    try appendGzipPlainI64DataPage(&count_chunk, alloc, &[_]i64{ 1, 2, 3 });
    var zcount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer zcount_chunk.deinit(alloc);
    try appendZstdPlainI64FixtureDataPage(&zcount_chunk, alloc);

    var owned = try buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{
        .{
            .column_id = "amount",
            .bytes = amount_chunk.items,
        },
        .{
            .column_id = "count",
            .bytes = count_chunk.items,
        },
        .{
            .column_id = "zcount",
            .bytes = zcount_chunk.items,
        },
    });
    defer owned.deinit(alloc);

    try owned.batch.validate();
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20, 30 }, owned.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1, 2, 3 }, owned.batch.columns[1].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 1, 2, 3 }, owned.batch.columns[2].values.i64);

    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{ "amount", "count", "zcount" });
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);

    @memcpy(inventory.files[0].row_groups[0].column_chunks[0].compression_codec[0..6], "brotli");
    try std.testing.expectError(error.UnsupportedParquetPage, planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{"amount"}));
    try std.testing.expectError(error.UnsupportedParquetPage, buildSupportedI64RowGroupBatchAlloc(alloc, inventory, "part-a.parquet", 0, &[_]ColumnChunkInput{.{
        .column_id = "amount",
        .bytes = amount_chunk.items,
    }}));
}

test "parquet row group source scans through lake rows" {
    const alloc = std.testing.allocator;

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2048,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = 100,
                .total_byte_len = 64,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "plain"),
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = 200,
                .total_byte_len = 64,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 200,
                    .compressed_len = 64,
                    .uncompressed_len = 64,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                }}),
            },
        }),
    };
    try inventory.validate();

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainI64DataPage(&first_chunk, alloc, &[_]i64{ 10, 20 });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&second_chunk, alloc, &[_]i64{ 30, 40 });
    try appendDictionaryI64DataPage(&second_chunk, alloc, 2, 1, &[_]u8{ 3, 0b00000010 });

    const first_chunks = [_]ColumnChunkInput{.{ .column_id = "amount", .bytes = first_chunk.items }};
    const second_chunks = [_]ColumnChunkInput{.{ .column_id = "amount", .bytes = second_chunk.items }};
    const row_groups = [_]RowGroupInput{
        .{ .file_id = "part-a.parquet", .row_group_ordinal = 0, .chunks = &first_chunks },
        .{ .file_id = "part-a.parquet", .row_group_ordinal = 1, .chunks = &second_chunks },
    };
    var source = try RowGroupSource.init(inventory, &row_groups);
    defer source.deinit(alloc);

    const projection = [_][]const u8{"amount"};
    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "amount",
            .op = .eq_i64,
            .i64_value = 30,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(i64, 30), result.rows[0].find("amount").?.value.?.i64);
    const row_ref = result.rows[0].row_ref.external;
    try std.testing.expectEqualStrings("part-a.parquet", row_ref.file_id);
    try std.testing.expectEqual(@as(u32, 1), row_ref.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 0), row_ref.row_ordinal);
}

test "parquet object range row group source reads chunks into lake rows" {
    const alloc = std.testing.allocator;

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainI64DataPage(&first_chunk, alloc, &[_]i64{ 10, 20 });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainI64DictionaryPage(&second_chunk, alloc, &[_]i64{ 30, 40 });
    try appendDictionaryI64DataPage(&second_chunk, alloc, 2, 1, &[_]u8{ 3, 0b00000010 });

    const first_offset: usize = 100;
    const second_offset: usize = 200;
    const object_len = second_offset + second_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[first_offset..][0..first_chunk.items.len], first_chunk.items);
    @memcpy(object_bytes[second_offset..][0..second_chunk.items.len], second_chunk.items);

    const MemoryRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = first_offset,
                .total_byte_len = first_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = first_offset,
                    .compressed_len = first_chunk.items.len,
                    .uncompressed_len = first_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = second_offset,
                .total_byte_len = second_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = second_offset,
                    .compressed_len = second_chunk.items.len,
                    .uncompressed_len = second_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "rle_dictionary"),
                }}),
            },
        }),
    };
    try inventory.validate();

    const projection = [_][]const u8{"amount"};
    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &projection);
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), plan.row_groups.len);
    try std.testing.expectEqualStrings("part-a.parquet", plan.row_groups[0].file_id);
    try std.testing.expectEqual(@as(u32, 0), plan.row_groups[0].row_group_ordinal);
    try std.testing.expectEqual(@as(u32, 1), plan.row_groups[1].row_group_ordinal);
    try std.testing.expectError(
        error.ParquetColumnNotFound,
        planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &[_][]const u8{"missing"}),
    );

    var source = try ObjectRangeRowGroupSource.init(range_reader.reader(), inventory, plan.row_groups);
    defer source.deinit(alloc);

    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "amount",
            .op = .eq_i64,
            .i64_value = 40,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(i64, 40), result.rows[0].find("amount").?.value.?.i64);
    const row_ref = result.rows[0].row_ref.external;
    try std.testing.expectEqualStrings("part-a.parquet", row_ref.file_id);
    try std.testing.expectEqual(@as(u32, 1), row_ref.row_group_ordinal);
    try std.testing.expectEqual(@as(u64, 1), row_ref.row_ordinal);

    const deleted_row_refs = [_]rowsource.RowRef{.{ .external = .{
        .source_id = "events",
        .snapshot_id = "sha256:objects",
        .file_id = "part-a.parquet",
        .row_group_ordinal = 1,
        .row_ordinal = 1,
    } }};
    var filtered = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .deleted_row_refs = &deleted_row_refs,
    });
    defer filtered.deinit(alloc);

    try std.testing.expectEqual(@as(u32, 3), filtered.total);
    try std.testing.expectEqual(@as(usize, 3), filtered.rows.len);
    try std.testing.expectEqual(@as(i64, 10), filtered.rows[0].find("amount").?.value.?.i64);
    try std.testing.expectEqual(@as(i64, 20), filtered.rows[1].find("amount").?.value.?.i64);
    try std.testing.expectEqual(@as(i64, 30), filtered.rows[2].find("amount").?.value.?.i64);
}

test "parquet object range row group source coalesces adjacent projected chunks" {
    const alloc = std.testing.allocator;

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainI64DataPage(&tenant_chunk, alloc, &[_]i64{ 7, 8 });

    const amount_offset: usize = 100;
    const tenant_offset = amount_offset + amount_chunk.items.len;
    const object_len = tenant_offset + tenant_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[amount_offset..][0..amount_chunk.items.len], amount_chunk.items);
    @memcpy(object_bytes[tenant_offset..][0..tenant_chunk.items.len], tenant_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 2,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 2,
            .file_offset = amount_offset,
            .total_byte_len = amount_chunk.items.len + tenant_chunk.items.len,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = amount_offset,
                    .compressed_len = amount_chunk.items.len,
                    .uncompressed_len = amount_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = tenant_offset,
                    .compressed_len = tenant_chunk.items.len,
                    .uncompressed_len = tenant_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
            }),
        }}),
    };
    try inventory.validate();

    const projection = [_][]const u8{ "amount", "tenant" };
    const row_groups = [_]ObjectRangeRowGroupInput{.{
        .file_id = "part-a.parquet",
        .row_group_ordinal = 0,
        .projected_columns = &projection,
    }};
    var source = try ObjectRangeRowGroupSource.init(range_reader.reader(), inventory, &row_groups);
    defer source.deinit(alloc);
    var row_source = source.rowSource();
    const batch = (try row_source.next(alloc)).?;

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 2), batch.rowCount());
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20 }, batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 7, 8 }, batch.columns[1].values.i64);
    try std.testing.expect((try row_source.next(alloc)) == null);
}

test "parquet object range cache reuses coalesced projected chunks" {
    const alloc = std.testing.allocator;

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainI64DataPage(&tenant_chunk, alloc, &[_]i64{ 7, 8 });

    const amount_offset: usize = 100;
    const tenant_offset = amount_offset + amount_chunk.items.len;
    const object_len = tenant_offset + tenant_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[amount_offset..][0..amount_chunk.items.len], amount_chunk.items);
    @memcpy(object_bytes[tenant_offset..][0..tenant_chunk.items.len], tenant_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 2,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 2,
            .file_offset = amount_offset,
            .total_byte_len = amount_chunk.items.len + tenant_chunk.items.len,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = amount_offset,
                    .compressed_len = amount_chunk.items.len,
                    .uncompressed_len = amount_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = tenant_offset,
                    .compressed_len = tenant_chunk.items.len,
                    .uncompressed_len = tenant_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
            }),
        }}),
    };
    try inventory.validate();

    const projection = [_][]const u8{ "amount", "tenant" };
    var first = try buildSupportedI64RowGroupBatchFromCachedCoalescedObjectRangeReaderAlloc(
        alloc,
        range_reader.reader(),
        &cache,
        inventory,
        "part-a.parquet",
        0,
        &projection,
        .{},
    );
    defer first.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);

    var second = try buildSupportedI64RowGroupBatchFromCachedCoalescedObjectRangeReaderAlloc(
        alloc,
        range_reader.reader(),
        &cache,
        inventory,
        "part-a.parquet",
        0,
        &projection,
        .{},
    );
    defer second.deinit(alloc);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), stats.misses);
    try std.testing.expectEqual(@as(usize, 1), stats.hits);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 10, 20 }, second.batch.columns[0].values.i64);
    try std.testing.expectEqualSlices(i64, &[_]i64{ 7, 8 }, second.batch.columns[1].values.i64);
}

test "lake persistent object range cache durability is cache-only by default and explicit when durable" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const alloc = std.testing.allocator;
    const default_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/default-cache", .{tmp.sub_path});
    defer alloc.free(default_root);
    const durable_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/durable-cache", .{tmp.sub_path});
    defer alloc.free(durable_root);
    var default_cache = try PersistentObjectRangeCache.init(io, default_root);
    defer default_cache.deinit();
    try std.testing.expectEqual(PersistentObjectRangeCacheDurability.cache_only, default_cache.configuredPolicy().durability);
    var durable_cache = try PersistentObjectRangeCache.initWithDurability(io, durable_root, .durable);
    defer durable_cache.deinit();
    try std.testing.expectEqual(PersistentObjectRangeCacheDurability.durable, durable_cache.configuredPolicy().durability);
}

test "lake persistent object range cache bounds write-behind admission" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/bounded-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    var persistent = try PersistentObjectRangeCache.initWithPolicy(io_impl.io(), cache_root, .plaintext, .{
        .max_total_bytes = 1024,
        .max_entries = 4,
        .max_write_queue_bytes = 4,
        .max_write_queue_entries = 1,
        .max_cache_key_bytes = 3,
    });
    defer persistent.deinit();

    try std.testing.expectEqual(
        PersistentObjectRangeCacheEnqueueResult.dropped,
        persistent.enqueueWrite("key", "payload"),
    );
    const stats = persistent.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.writes_dropped);
    try std.testing.expectEqual(@as(usize, 7), stats.dropped_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.drops_queue);
    try std.testing.expectEqual(@as(usize, 0), stats.drops_policy);
    try std.testing.expectEqual(@as(usize, 0), stats.queued_entries);
    try std.testing.expect((try persistent.readAlloc(alloc, "long", 1)) == null);
    try std.testing.expectEqual(@as(usize, 1), persistent.statsSnapshot().read_misses);
}

test "lake persistent cache admits native-clock capacity with an offset Io awake clock" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const native_io = io_impl.io();
    var shifted_vtable = native_io.vtable.*;
    const Clock = struct {
        fn now(_: ?*anyopaque, clock: std.Io.Clock) std.Io.Timestamp {
            if (clock == .awake) return .{ .nanoseconds = 1 };
            return std.testing.io.vtable.now(std.testing.io.userdata, clock);
        }
        fn observe(_: *anyopaque) !resource_manager_mod.CapacityObservation {
            return .{ .available_bytes = 1024 * 1024 * 1024 * 1024, .capacity_bytes = 1024 * 1024 * 1024 * 1024, .observed_at_ns = @import("antfly_platform").time.monotonicNs(), .valid_for_ns = 5 * std.time.ns_per_s };
        }
    };
    shifted_vtable.now = Clock.now;
    const io: std.Io = .{ .userdata = native_io.userdata, .vtable = &shifted_vtable };
    var manager = resource_manager_mod.ResourceManager.init(.{});
    defer manager.deinit(a);
    var tag: u8 = 0;
    try manager.installCapacitySource(.{ .ptr = &tag, .domain_id = 7, .observe = Clock.observe });
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/clock-cache", .{tmp.sub_path});
    defer a.free(root);
    {
        var cache = try PersistentObjectRangeCache.initWithPolicyAndResources(io, root, .plaintext, .{}, .{ .resource_manager = &manager });
        defer cache.deinit();
        try std.testing.expectEqual(.enqueued, cache.enqueueWrite("key", "data"));
        cache.flush();
        try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().writes_completed);
        try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().writes_dropped);
    }
    var restarted = try PersistentObjectRangeCache.init(io, root);
    defer restarted.deinit();
    const bytes = (try restarted.readAlloc(a, "key", 4)).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("data", bytes);
    try std.testing.expectEqual(@as(usize, 1), restarted.statsSnapshot().read_hits);
}

test "lake persistent object range cache retains asynchronous write error reasons" {
    if (comptime @import("builtin").os.tag == .windows) return error.SkipZigTest;
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/writes", .{tmp.sub_path});
    defer a.free(root);
    const moved = try std.fmt.allocPrint(a, "{s}-moved", .{root});
    defer a.free(moved);
    var disk = try PersistentObjectRangeCache.init(io, root);
    defer disk.deinit();
    // Move only this test's private cache directory. The worker still owns
    // its lock but the configured write destination no longer exists.
    try std.Io.Dir.rename(std.Io.Dir.cwd(), root, std.Io.Dir.cwd(), moved, io);
    try std.testing.expectEqual(PersistentObjectRangeCacheEnqueueResult.enqueued, disk.enqueueWrite("key", "data"));
    disk.flush();
    const stats = disk.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.write_errors);
    try std.testing.expectEqualStrings("FileNotFound", stats.last_write_error.?);
    try std.testing.expectEqual(@as(usize, 0), stats.writes_dropped);
    try std.testing.expectEqual(@as(usize, 0), stats.queued_entries);
}
test "lake persistent object range cache evicts least recently used entries within disk ceilings" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/lru-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    const one_entry_bytes = persistentObjectRangeEncodedLen("key-a".len, "data".len).?;
    var persistent = try PersistentObjectRangeCache.initWithPolicy(io_impl.io(), cache_root, .plaintext, .{
        .max_total_bytes = one_entry_bytes * 2,
        .max_entries = 2,
        .max_write_queue_bytes = 1024,
        .max_write_queue_entries = 4,
    });
    defer persistent.deinit();

    try std.testing.expectEqual(.enqueued, persistent.enqueueWrite("key-a", "data"));
    persistent.flush();
    try std.testing.expectEqual(.enqueued, persistent.enqueueWrite("key-b", "data"));
    persistent.flush();
    const touched = (try persistent.readAlloc(alloc, "key-a", 4)).?;
    defer alloc.free(touched);
    try std.testing.expectEqualStrings("data", touched);
    try std.testing.expectEqual(.enqueued, persistent.enqueueWrite("key-c", "data"));
    persistent.flush();

    try std.testing.expect((try persistent.readAlloc(alloc, "key-b", 4)) == null);
    const retained_a = (try persistent.readAlloc(alloc, "key-a", 4)).?;
    defer alloc.free(retained_a);
    const retained_c = (try persistent.readAlloc(alloc, "key-c", 4)).?;
    defer alloc.free(retained_c);
    const stats = persistent.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), stats.entries);
    try std.testing.expectEqual(one_entry_bytes * 2, stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.evicted_entries);
    try std.testing.expectEqual(one_entry_bytes, stats.evicted_bytes);
    try std.testing.expectEqual(@as(usize, 3), stats.read_hits);
    try std.testing.expectEqual(@as(usize, 1), stats.read_misses);
    try std.testing.expectEqual(@as(usize, 3), stats.writes_completed);
}

test "lake persistent object range cache removes interrupted and corrupted entries" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/cleanup-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    const temporary_path = try std.fmt.allocPrint(
        alloc,
        "{s}/aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.tmp-orphan",
        .{cache_root},
    );
    defer alloc.free(temporary_path);
    try persistentObjectRangeEnsureParentDir(io, temporary_path);
    try persistentObjectRangeWriteFileAtomically(io, temporary_path, "partial", .cache_only);

    var persistent = try PersistentObjectRangeCache.init(io, cache_root);
    defer persistent.deinit();
    try std.testing.expectEqual(@as(usize, 1), persistent.statsSnapshot().temporary_files_removed);

    try std.testing.expectEqual(.enqueued, persistent.enqueueWrite("corrupt-key", "data"));
    persistent.flush();
    const corrupt_path = try persistent.cachePathAlloc(alloc, "corrupt-key");
    defer alloc.free(corrupt_path);
    try persistentObjectRangeWriteFileAtomically(io, corrupt_path, "corrupt", .cache_only);
    try std.testing.expect((try persistent.readAlloc(alloc, "corrupt-key", 4)) == null);
    const stats = persistent.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.corrupt_entries_removed);
    try std.testing.expectEqual(@as(usize, 0), stats.entries);
    try std.testing.expectEqual(@as(usize, 0), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.read_misses);
}

test "lake persistent object range cache bounds startup inventory and drains accepted writes" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/startup-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    const keys = [_][]const u8{ "startup-a", "startup-b", "startup-c" };
    for (keys) |key| {
        const filename = try objectRangeCacheKeyDigestHexAlloc(alloc, key);
        defer alloc.free(filename);
        const path = try std.fs.path.join(alloc, &.{ cache_root, filename });
        defer alloc.free(path);
        try persistentObjectRangeEnsureParentDir(io, path);
        try persistentObjectRangeWriteEntryAtomically(io, path, key, "data", .cache_only);
    }

    {
        var persistent = try PersistentObjectRangeCache.initWithPolicy(io, cache_root, .plaintext, .{
            .max_total_bytes = 1024,
            .max_entries = 1,
            .max_write_queue_bytes = 1024,
            .max_write_queue_entries = 2,
        });
        defer persistent.deinit();
        const stats = persistent.statsSnapshot();
        try std.testing.expectEqual(@as(usize, 1), stats.entries);
        try std.testing.expectEqual(@as(usize, 2), stats.evicted_entries);
        try std.testing.expectEqual(.enqueued, persistent.enqueueWrite("shutdown-write", "next"));
    }

    var reopened = try PersistentObjectRangeCache.initWithPolicy(io, cache_root, .plaintext, .{
        .max_total_bytes = 1024,
        .max_entries = 2,
        .max_write_queue_bytes = 1024,
        .max_write_queue_entries = 2,
    });
    defer reopened.deinit();
    const drained = (try reopened.readAlloc(alloc, "shutdown-write", 4)).?;
    defer alloc.free(drained);
    try std.testing.expectEqualStrings("next", drained);
}

test "parquet object range cache reuses persistent validated ranges" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/range-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    var persistent = try PersistentObjectRangeCache.init(io_impl.io(), cache_root);
    defer persistent.deinit();

    const CountingRangeReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{ .ctx = self, .read_range_alloc = readRangeAlloc };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingRangeReader{ .body = "0123456789" };
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "events/part-a.parquet",
            .byte_len = 10,
            .version = .{ .etag = "etag-a" },
        },
        .range = .{ .offset = 2, .len = 4 },
        .purpose = .parquet_footer,
    };

    {
        var cache = ObjectRangeCache{ .persistent = &persistent };
        defer cache.deinit(alloc);
        const bytes = try cache.readAlloc(alloc, reader.reader(), read);
        defer alloc.free(bytes);
        try std.testing.expectEqualStrings("2345", bytes);
        try std.testing.expectEqual(@as(usize, 1), reader.read_count);
        const stats = cache.statsSnapshot();
        try std.testing.expectEqual(@as(usize, 1), stats.misses);
        try std.testing.expectEqual(@as(usize, 0), stats.hits);
    }

    persistent.flush();

    {
        var cache = ObjectRangeCache{ .persistent = &persistent };
        defer cache.deinit(alloc);
        const bytes = try cache.readAlloc(alloc, reader.reader(), read);
        defer alloc.free(bytes);
        try std.testing.expectEqualStrings("2345", bytes);
        try std.testing.expectEqual(@as(usize, 1), reader.read_count);
        const stats = cache.statsSnapshot();
        try std.testing.expectEqual(@as(usize, 0), stats.misses);
        try std.testing.expectEqual(@as(usize, 1), stats.hits);
        try std.testing.expectEqual(@as(usize, 4), stats.stored_bytes);
    }
}

test "parquet object range cache ignores corrupted persistent ranges" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/range-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    var persistent = try PersistentObjectRangeCache.init(io, cache_root);
    defer persistent.deinit();

    const CountingRangeReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{ .ctx = self, .read_range_alloc = readRangeAlloc };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingRangeReader{ .body = "0123456789" };
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "events/part-a.parquet",
            .byte_len = 10,
            .version = .{ .etag = "etag-a" },
        },
        .range = .{ .offset = 2, .len = 4 },
        .purpose = .parquet_footer,
    };
    const cache_key = try read.cacheKeyAlloc(alloc);
    defer alloc.free(cache_key);
    const corrupted_path = try persistent.cachePathAlloc(alloc, cache_key);
    defer alloc.free(corrupted_path);
    try persistentObjectRangeEnsureParentDir(io, corrupted_path);
    try persistentObjectRangeWriteFileAtomically(io, corrupted_path, "not-a-valid-cache-entry", .cache_only);

    var cache = ObjectRangeCache{ .persistent = &persistent };
    defer cache.deinit(alloc);
    const bytes = try cache.readAlloc(alloc, reader.reader(), read);
    defer alloc.free(bytes);
    try std.testing.expectEqualStrings("2345", bytes);
    try std.testing.expectEqual(@as(usize, 1), reader.read_count);
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.misses);
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
}

test "lake persistent object range cache rejects an otherwise valid overlong entry" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/range-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    var persistent = try PersistentObjectRangeCache.init(io, cache_root);
    defer persistent.deinit();
    const cache_key = "bucket=test:key=part.parquet:offset=2:len=4";
    const path = try persistent.cachePathAlloc(alloc, cache_key);
    defer alloc.free(path);
    const encoded = try persistentObjectRangeEncodeAlloc(alloc, cache_key, "2345");
    defer alloc.free(encoded);
    const overlong = try alloc.alloc(u8, encoded.len + 1);
    defer alloc.free(overlong);
    @memcpy(overlong[0..encoded.len], encoded);
    overlong[encoded.len] = 0xaa;
    try persistentObjectRangeEnsureParentDir(io, path);
    try persistentObjectRangeWriteFileAtomically(io, path, overlong, .cache_only);

    try std.testing.expect((try persistent.readAlloc(alloc, cache_key, 4)) == null);
    try std.testing.expectError(
        error.InvalidLakeRangeRead,
        persistent.readAlloc(alloc, cache_key, range_io.max_physical_range_read_bytes + 1),
    );
}

test "parquet object range cache rejects mismatched persistent provenance" {
    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const cache_root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/range-cache", .{tmp.sub_path});
    defer alloc.free(cache_root);
    var persistent = try PersistentObjectRangeCache.init(io, cache_root);
    defer persistent.deinit();

    const CountingRangeReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{ .ctx = self, .read_range_alloc = readRangeAlloc };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingRangeReader{ .body = "0123456789" };
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "events/part-a.parquet",
            .byte_len = 10,
            .version = .{ .etag = "etag-a" },
        },
        .range = .{ .offset = 2, .len = 4 },
        .purpose = .parquet_footer,
    };
    const cache_key = try read.cacheKeyAlloc(alloc);
    defer alloc.free(cache_key);
    const mismatched_path = try persistent.cachePathAlloc(alloc, cache_key);
    defer alloc.free(mismatched_path);
    const encoded = try persistentObjectRangeEncodeAlloc(alloc, "bucket=other:key=events/part-a.parquet", "2345");
    defer alloc.free(encoded);
    try persistentObjectRangeEnsureParentDir(io, mismatched_path);
    try persistentObjectRangeWriteFileAtomically(io, mismatched_path, encoded, .cache_only);

    var cache = ObjectRangeCache{ .persistent = &persistent };
    defer cache.deinit(alloc);
    const bytes = try cache.readAlloc(alloc, reader.reader(), read);
    defer alloc.free(bytes);
    try std.testing.expectEqualStrings("2345", bytes);
    try std.testing.expectEqual(@as(usize, 1), reader.read_count);
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), stats.misses);
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
}

test "parquet object range reader rejects malformed range lengths" {
    const alloc = std.testing.allocator;
    const MalformedRangeReader = struct {
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            _ = offset;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            return try a.dupe(u8, self.body[0..@min(self.body.len, len + 1)]);
        }
    };

    var short_reader = MalformedRangeReader{ .body = "abc" };
    try std.testing.expectError(
        error.InvalidLakeRangeRead,
        short_reader.reader().readAlloc(alloc, "bucket", "object", 0, 4),
    );

    var long_reader = MalformedRangeReader{ .body = "abcde" };
    try std.testing.expectError(
        error.InvalidLakeRangeRead,
        long_reader.reader().readAlloc(alloc, "bucket", "object", 0, 4),
    );
}

test "parquet object range cache rejects corrupted cached range lengths" {
    const alloc = std.testing.allocator;
    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);

    const file = external_source.FileEntry{
        .file_id = @constCast("part-a.parquet"),
        .object_uri = @constCast("s3://bucket/events/part-a.parquet"),
        .etag = @constCast("etag-a"),
        .byte_len = 16,
        .row_count = 1,
        .row_groups = &.{},
    };
    const object = try range_io.objectRefForExternalFileUri(file);
    const read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 4, .len = 6 },
        .purpose = .parquet_column_chunk,
        .decoded_column_id = "amount",
    };
    const cache_key = try read.cacheKeyAlloc(alloc);
    const stored = try alloc.dupe(u8, "short");
    try cache.entries.put(alloc, cache_key, .{
        .bytes = stored,
        .checksum = objectRangeCacheDigest(stored),
    });

    const UnusedReader = struct {
        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = ctx;
            _ = bucket;
            _ = key;
            _ = offset;
            return try a.alloc(u8, len);
        }
    };
    var reader = UnusedReader{};

    try std.testing.expectError(
        error.InvalidLakeRangeRead,
        cache.readAlloc(alloc, reader.reader(), read),
    );
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
    try std.testing.expectEqual(@as(usize, 0), stats.misses);
}

test "parquet object range cache enforces fetch admission before reader invocation" {
    const alloc = std.testing.allocator;
    const CountingReader = struct {
        calls: usize = 0,

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            _ = offset;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            return try a.alloc(u8, len);
        }
    };
    var reader_impl = CountingReader{};
    const reader = ObjectRangeReader{
        .ctx = &reader_impl,
        .read_range_alloc = CountingReader.readRangeAlloc,
    };
    var policy = ObjectRangeCachePolicy{};
    policy.setFetchLimit(1);
    var cache = ObjectRangeCache{ .policy = policy };
    defer cache.deinit(alloc);
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "object",
            .byte_len = 2,
            .version = .{ .etag = "etag" },
        },
        .range = .{ .offset = 0, .len = 2 },
        .purpose = .parquet_column_chunk,
    };
    try std.testing.expectError(error.LakeRangeReadTooLarge, cache.readAlloc(alloc, reader, read));
    try std.testing.expectEqual(@as(usize, 0), reader_impl.calls);
}

test "parquet object range cache releases its cache key when a source read fails" {
    const alloc = std.testing.allocator;
    const FailingReader = struct {
        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = ctx;
            _ = a;
            _ = bucket;
            _ = key;
            _ = offset;
            _ = len;
            return error.TestRangeReadFailure;
        }
    };
    var unused: u8 = 0;
    const reader = ObjectRangeReader{ .ctx = &unused, .read_range_alloc = FailingReader.readRangeAlloc };
    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "object",
            .byte_len = 2,
            .version = .{ .etag = "etag" },
        },
        .range = .{ .offset = 0, .len = 2 },
        .purpose = .parquet_column_chunk,
    };

    try std.testing.expectError(error.TestRangeReadFailure, cache.readAlloc(alloc, reader, read));
}

test "parquet serving cache capacity does not reject larger safe reads" {
    const alloc = std.testing.allocator;
    const Reader = struct {
        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = ctx;
            _ = bucket;
            _ = key;
            _ = offset;
            return try a.alloc(u8, len);
        }
    };
    var unused: u8 = 0;
    const reader = ObjectRangeReader{ .ctx = &unused, .read_range_alloc = Reader.readRangeAlloc };
    var cache = ObjectRangeCache.initWithLakeServingDefaults(1);
    defer cache.deinit(alloc);
    const read = range_io.RangeRead{
        .object = .{
            .bucket = "bucket",
            .key = "object",
            .byte_len = 2,
            .version = .{ .etag = "etag" },
        },
        .range = .{ .offset = 0, .len = 2 },
        .purpose = .parquet_column_chunk,
    };
    const bytes = try cache.readAlloc(alloc, reader, read);
    defer alloc.free(bytes);
    try std.testing.expectEqual(@as(usize, 2), bytes.len);
    try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().stored_bytes);
    try std.testing.expectEqual(@as(usize, 2), cache.statsSnapshot().rejected_bytes);
}

test "parquet object range cache rejects corrupted cached range checksums" {
    const alloc = std.testing.allocator;
    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);

    const file = external_source.FileEntry{
        .file_id = @constCast("part-a.parquet"),
        .object_uri = @constCast("s3://bucket/events/part-a.parquet"),
        .etag = @constCast("etag-a"),
        .byte_len = 16,
        .row_count = 1,
        .row_groups = &.{},
    };
    const object = try range_io.objectRefForExternalFileUri(file);
    const read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 4, .len = 6 },
        .purpose = .parquet_column_chunk,
        .decoded_column_id = "amount",
    };
    const cache_key = try read.cacheKeyAlloc(alloc);
    const stored = try alloc.dupe(u8, "abcdef");
    try cache.entries.put(alloc, cache_key, .{
        .bytes = stored,
        .checksum = objectRangeCacheDigest("ghijkl"),
    });

    const UnusedReader = struct {
        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = ctx;
            _ = bucket;
            _ = key;
            _ = offset;
            return try a.alloc(u8, len);
        }
    };
    var reader = UnusedReader{};

    try std.testing.expectError(
        error.InvalidLakeRangeRead,
        cache.readAlloc(alloc, reader.reader(), read),
    );
    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 0), stats.hits);
    try std.testing.expectEqual(@as(usize, 0), stats.misses);
}

test "parquet object range cache accounts bytes by cache lane" {
    const alloc = std.testing.allocator;
    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);

    const CountingReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingReader{ .body = "abcdefghijklmnopqrstuvwxyz" };
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .byte_len = 26,
        .version = .{ .etag = "etag-a" },
    };
    const metadata_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 4 },
        .purpose = .parquet_footer,
    };
    const chunk_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 8, .len = 6 },
        .purpose = .parquet_column_chunk,
        .decoded_column_id = "amount",
    };

    const metadata_first = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_first);
    const chunk_first = try cache.readAlloc(alloc, reader.reader(), chunk_read);
    defer alloc.free(chunk_first);
    const metadata_second = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_second);
    const chunk_second = try cache.readAlloc(alloc, reader.reader(), chunk_read);
    defer alloc.free(chunk_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), reader.read_count);
    try std.testing.expectEqual(@as(usize, 2), stats.misses);
    try std.testing.expectEqual(@as(usize, 2), stats.hits);
    try std.testing.expectEqual(@as(usize, 10), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.metadata).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.metadata).misses);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.metadata).hits);
    try std.testing.expectEqual(@as(usize, 6), stats.lane(.compressed_range).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.compressed_range).misses);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.compressed_range).hits);
}

test "parquet object range cache applies lane admission limits independently" {
    const alloc = std.testing.allocator;
    var cache = ObjectRangeCache{
        .policy = ObjectRangeCachePolicy.withLaneLimit(.broad_scan_scratch, 0),
    };
    defer cache.deinit(alloc);

    const CountingReader = struct {
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            _ = offset;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.read_count += 1;
            const bytes = try a.alloc(u8, len);
            @memset(bytes, 'x');
            return bytes;
        }
    };
    var reader = CountingReader{};
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/scan.tmp",
        .byte_len = 64,
        .version = .{ .etag = "etag-a" },
    };
    const scratch_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 8 },
        .purpose = .broad_scan_scratch,
    };
    const metadata_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 8, .len = 4 },
        .purpose = .parquet_footer,
    };

    const scratch_first = try cache.readAlloc(alloc, reader.reader(), scratch_read);
    defer alloc.free(scratch_first);
    const scratch_second = try cache.readAlloc(alloc, reader.reader(), scratch_read);
    defer alloc.free(scratch_second);
    const metadata_first = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_first);
    const metadata_second = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 3), reader.read_count);
    try std.testing.expectEqual(@as(usize, 3), stats.misses);
    try std.testing.expectEqual(@as(usize, 1), stats.hits);
    try std.testing.expectEqual(@as(usize, 4), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 16), stats.rejected_bytes);
    try std.testing.expectEqual(@as(usize, 0), stats.lane(.broad_scan_scratch).stored_bytes);
    try std.testing.expectEqual(@as(usize, 16), stats.lane(.broad_scan_scratch).rejected_bytes);
    try std.testing.expectEqual(@as(usize, 2), stats.lane(.broad_scan_scratch).misses);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.metadata).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.metadata).hits);
}

test "parquet object range cache evicts within one lane without evicting metadata" {
    const alloc = std.testing.allocator;
    var policy = ObjectRangeCachePolicy{};
    policy.setLaneLimit(.compressed_range, 6);
    var cache = ObjectRangeCache{ .policy = policy };
    defer cache.deinit(alloc);

    const CountingReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingReader{ .body = "abcdefghijklmnopqrstuvwxyz" };
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .byte_len = 26,
        .version = .{ .etag = "etag-a" },
    };
    const metadata_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 4 },
        .purpose = .parquet_footer,
    };
    const chunk_a = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 4, .len = 6 },
        .purpose = .parquet_column_chunk,
        .decoded_column_id = "amount",
    };
    const chunk_b = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 10, .len = 6 },
        .purpose = .parquet_column_chunk,
        .decoded_column_id = "tenant",
    };

    const metadata_first = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_first);
    const chunk_a_first = try cache.readAlloc(alloc, reader.reader(), chunk_a);
    defer alloc.free(chunk_a_first);
    const chunk_b_first = try cache.readAlloc(alloc, reader.reader(), chunk_b);
    defer alloc.free(chunk_b_first);
    const metadata_second = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_second);
    const chunk_a_second = try cache.readAlloc(alloc, reader.reader(), chunk_a);
    defer alloc.free(chunk_a_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 4), reader.read_count);
    try std.testing.expectEqual(@as(usize, 4), stats.misses);
    try std.testing.expectEqual(@as(usize, 1), stats.hits);
    try std.testing.expectEqual(@as(usize, 10), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 12), stats.evicted_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.metadata).stored_bytes);
    try std.testing.expectEqual(@as(usize, 0), stats.lane(.metadata).evicted_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.metadata).hits);
    try std.testing.expectEqual(@as(usize, 6), stats.lane(.compressed_range).stored_bytes);
    try std.testing.expectEqual(@as(usize, 12), stats.lane(.compressed_range).evicted_bytes);
}

test "parquet object range cache protects serving sidecars from broad scans" {
    const alloc = std.testing.allocator;
    var policy = ObjectRangeCachePolicy{};
    policy.setTotalLimit(10);
    policy.protectLane(.serving_sidecar);
    var cache = ObjectRangeCache{ .policy = policy };
    defer cache.deinit(alloc);

    const CountingReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingReader{ .body = "abcdefghijklmnop" };
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/sidecar-and-scratch.bin",
        .byte_len = 16,
        .version = .{ .etag = "etag-a" },
    };
    const sidecar_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 8 },
        .purpose = .sidecar_payload,
    };
    const scratch_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 8, .len = 4 },
        .purpose = .broad_scan_scratch,
    };

    const sidecar_first = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_first);
    const scratch_first = try cache.readAlloc(alloc, reader.reader(), scratch_read);
    defer alloc.free(scratch_first);
    const sidecar_second = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), stats.hits);
    try std.testing.expectEqual(@as(usize, 8), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.rejected_bytes);
    try std.testing.expectEqual(@as(usize, 8), stats.lane(.serving_sidecar).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.serving_sidecar).hits);
    try std.testing.expectEqual(@as(usize, 0), stats.lane(.broad_scan_scratch).stored_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.broad_scan_scratch).rejected_bytes);
}

test "parquet object range cache lets protected sidecars displace scratch" {
    const alloc = std.testing.allocator;
    var policy = ObjectRangeCachePolicy{};
    policy.setTotalLimit(10);
    policy.protectLane(.serving_sidecar);
    var cache = ObjectRangeCache{ .policy = policy };
    defer cache.deinit(alloc);

    const CountingReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingReader{ .body = "abcdefghijklmnop" };
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/sidecar-and-scratch.bin",
        .byte_len = 16,
        .version = .{ .etag = "etag-a" },
    };
    const scratch_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 8, .len = 4 },
        .purpose = .broad_scan_scratch,
    };
    const sidecar_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 8 },
        .purpose = .sidecar_payload,
    };

    const scratch_first = try cache.readAlloc(alloc, reader.reader(), scratch_read);
    defer alloc.free(scratch_first);
    const sidecar_first = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_first);
    const sidecar_second = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), stats.hits);
    try std.testing.expectEqual(@as(usize, 8), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.evicted_bytes);
    try std.testing.expectEqual(@as(usize, 8), stats.lane(.serving_sidecar).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.serving_sidecar).hits);
    try std.testing.expectEqual(@as(usize, 0), stats.lane(.broad_scan_scratch).stored_bytes);
    try std.testing.expectEqual(@as(usize, 4), stats.lane(.broad_scan_scratch).evicted_bytes);
}

test "parquet object range cache serving defaults protect metadata and sidecars" {
    const alloc = std.testing.allocator;
    var cache = ObjectRangeCache.initWithLakeServingDefaults(16);
    defer cache.deinit(alloc);

    const CountingReader = struct {
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var reader = CountingReader{ .body = "abcdefghijklmnopqrstuvwxyz" };
    const object = range_io.ObjectRef{
        .bucket = "bucket",
        .key = "events/default-policy.bin",
        .byte_len = 26,
        .version = .{ .etag = "etag-a" },
    };
    const metadata_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 0, .len = 8 },
        .purpose = .parquet_footer,
    };
    const sidecar_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 8, .len = 8 },
        .purpose = .sidecar_payload,
    };
    const scratch_read = range_io.RangeRead{
        .object = object,
        .range = .{ .offset = 16, .len = 2 },
        .purpose = .broad_scan_scratch,
    };

    try std.testing.expect(cache.policy.isProtected(.metadata));
    try std.testing.expect(cache.policy.isProtected(.serving_sidecar));
    try std.testing.expectEqual(@as(?usize, 2), cache.policy.laneLimit(.broad_scan_scratch));

    const metadata_first = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_first);
    const sidecar_first = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_first);
    const scratch_first = try cache.readAlloc(alloc, reader.reader(), scratch_read);
    defer alloc.free(scratch_first);
    const metadata_second = try cache.readAlloc(alloc, reader.reader(), metadata_read);
    defer alloc.free(metadata_second);
    const sidecar_second = try cache.readAlloc(alloc, reader.reader(), sidecar_read);
    defer alloc.free(sidecar_second);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 3), reader.read_count);
    try std.testing.expectEqual(@as(usize, 2), stats.hits);
    try std.testing.expectEqual(@as(usize, 16), stats.stored_bytes);
    try std.testing.expectEqual(@as(usize, 2), stats.rejected_bytes);
    try std.testing.expectEqual(@as(usize, 8), stats.lane(.metadata).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.metadata).hits);
    try std.testing.expectEqual(@as(usize, 8), stats.lane(.serving_sidecar).stored_bytes);
    try std.testing.expectEqual(@as(usize, 1), stats.lane(.serving_sidecar).hits);
    try std.testing.expectEqual(@as(usize, 0), stats.lane(.broad_scan_scratch).stored_bytes);
    try std.testing.expectEqual(@as(usize, 2), stats.lane(.broad_scan_scratch).rejected_bytes);
}

test "parquet object range rows query filters on unprojected column" {
    const alloc = std.testing.allocator;

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainI64DataPage(&tenant_chunk, alloc, &[_]i64{ 7, 8, 9 });

    const amount_offset: usize = 100;
    const tenant_offset = amount_offset + amount_chunk.items.len;
    const object_len = tenant_offset + tenant_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[amount_offset..][0..amount_chunk.items.len], amount_chunk.items);
    @memcpy(object_bytes[tenant_offset..][0..tenant_chunk.items.len], tenant_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 3,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 3,
            .file_offset = amount_offset,
            .total_byte_len = amount_chunk.items.len + tenant_chunk.items.len,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = amount_offset,
                    .compressed_len = amount_chunk.items.len,
                    .uncompressed_len = amount_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
                .{
                    .column_id = try alloc.dupe(u8, "tenant"),
                    .file_offset = tenant_offset,
                    .compressed_len = tenant_chunk.items.len,
                    .uncompressed_len = tenant_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                },
            }),
        }}),
    };
    try inventory.validate();

    const projection = [_][]const u8{"amount"};
    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "tenant",
            .op = .eq_i64,
            .i64_value = 8,
        },
        .coalesce_options = .{},
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(usize, 1), result.rows[0].cells.len);
    try std.testing.expectEqualStrings("amount", result.rows[0].cells[0].name);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
}

test "parquet object range rows query rejects sidecars without binding" {
    const alloc = std.testing.allocator;
    const DummyRangeReader = struct {
        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            _: *anyopaque,
            _: Allocator,
            _: []const u8,
            _: []const u8,
            _: u64,
            _: usize,
        ) ![]u8 {
            return error.TestUnexpectedResult;
        }
    };
    var reader = DummyRangeReader{};

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 0),
    };
    defer inventory.deinit(alloc);

    const projection = [_][]const u8{"amount"};
    const desired = [_]lake_sidecar_selection.DesiredSidecar{.{ .kind = .vector }};
    try std.testing.expectError(error.InvalidLakeSidecarSelection, querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .reader = reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .desired_sidecars = &desired,
    }));
}

test "parquet object range rows query prunes row groups with i64 statistics" {
    const alloc = std.testing.allocator;

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainI64DataPage(&first_chunk, alloc, &[_]i64{ 10, 20 });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainI64DataPage(&second_chunk, alloc, &[_]i64{ 30, 40 });

    const first_offset: usize = 100;
    const second_offset = first_offset + first_chunk.items.len + 32;
    const object_len = second_offset + second_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[first_offset..][0..first_chunk.items.len], first_chunk.items);
    @memcpy(object_bytes[second_offset..][0..second_chunk.items.len], second_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = first_offset,
                .total_byte_len = first_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = first_offset,
                    .compressed_len = first_chunk.items.len,
                    .uncompressed_len = first_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .stats_min_i64 = 10,
                    .stats_max_i64 = 20,
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = second_offset,
                .total_byte_len = second_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = second_offset,
                    .compressed_len = second_chunk.items.len,
                    .uncompressed_len = second_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .stats_min_i64 = 30,
                    .stats_max_i64 = 40,
                }}),
            },
        }),
    };
    try inventory.validate();

    const projection = [_][]const u8{"amount"};
    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "amount",
            .op = .eq_i64,
            .i64_value = 20,
        },
        .coalesce_options = .{},
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(u32, 0), result.rows[0].row_ref.external.row_group_ordinal);

    var empty = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "amount",
            .op = .eq_i64,
            .i64_value = 99,
        },
        .coalesce_options = .{},
    });
    defer empty.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 0), empty.rows.len);
    try std.testing.expectEqual(@as(u32, 0), empty.total);
}

test "parquet object range rows query prunes row groups with byte statistics" {
    const alloc = std.testing.allocator;

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainByteArrayDataPage(&first_chunk, alloc, &[_][]const u8{ "alpha", "beta" });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainByteArrayDataPage(&second_chunk, alloc, &[_][]const u8{ "delta", "echo" });

    const first_offset: usize = 128;
    const second_offset = first_offset + first_chunk.items.len + 64;
    const object_len = second_offset + second_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[first_offset..][0..first_chunk.items.len], first_chunk.items);
    @memcpy(object_bytes[second_offset..][0..second_chunk.items.len], second_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = first_offset,
                .total_byte_len = first_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "tag"),
                    .file_offset = first_offset,
                    .compressed_len = first_chunk.items.len,
                    .uncompressed_len = first_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .stats_min_bytes = try alloc.dupe(u8, "alpha"),
                    .stats_max_bytes = try alloc.dupe(u8, "beta"),
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = second_offset,
                .total_byte_len = second_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "tag"),
                    .file_offset = second_offset,
                    .compressed_len = second_chunk.items.len,
                    .uncompressed_len = second_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .stats_min_bytes = try alloc.dupe(u8, "delta"),
                    .stats_max_bytes = try alloc.dupe(u8, "echo"),
                }}),
            },
        }),
    };
    try inventory.validate();

    const projection = [_][]const u8{"tag"};
    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "tag",
            .op = .eq_bytes,
            .bytes_value = "delta",
        },
        .coalesce_options = .{},
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqualStrings("delta", result.rows[0].cells[0].value.?.bytes);
    try std.testing.expectEqual(@as(u32, 1), result.rows[0].row_ref.external.row_group_ordinal);
}

test "parquet object range rows query prunes row groups with boolean statistics" {
    const alloc = std.testing.allocator;

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainBoolDataPage(&first_chunk, alloc, &[_]bool{ false, false });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainBoolDataPage(&second_chunk, alloc, &[_]bool{ true, true });

    const first_offset: usize = 160;
    const second_offset = first_offset + first_chunk.items.len + 64;
    const object_len = second_offset + second_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[first_offset..][0..first_chunk.items.len], first_chunk.items);
    @memcpy(object_bytes[second_offset..][0..second_chunk.items.len], second_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = first_offset,
                .total_byte_len = first_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "active"),
                    .file_offset = first_offset,
                    .compressed_len = first_chunk.items.len,
                    .uncompressed_len = first_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "boolean"),
                    .stats_min_bool = false,
                    .stats_max_bool = false,
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = second_offset,
                .total_byte_len = second_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "active"),
                    .file_offset = second_offset,
                    .compressed_len = second_chunk.items.len,
                    .uncompressed_len = second_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "boolean"),
                    .stats_min_bool = true,
                    .stats_max_bool = true,
                }}),
            },
        }),
    };
    try inventory.validate();

    const projection = [_][]const u8{"active"};
    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "active",
            .op = .eq_bool,
            .bool_value = true,
        },
        .coalesce_options = .{},
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(true, result.rows[0].cells[0].value.?.bool);
    try std.testing.expectEqual(@as(u32, 1), result.rows[0].row_ref.external.row_group_ordinal);
}

test "parquet object range rows query prunes row groups with f64 statistics" {
    const alloc = std.testing.allocator;

    var first_chunk = std.ArrayListUnmanaged(u8).empty;
    defer first_chunk.deinit(alloc);
    try appendPlainF64DataPage(&first_chunk, alloc, &[_]f64{ 1.25, 1.5 });
    var second_chunk = std.ArrayListUnmanaged(u8).empty;
    defer second_chunk.deinit(alloc);
    try appendPlainF64DataPage(&second_chunk, alloc, &[_]f64{ 2.5, 3.5 });

    const first_offset: usize = 192;
    const second_offset = first_offset + first_chunk.items.len + 64;
    const object_len = second_offset + second_chunk.items.len;
    const object_bytes = try alloc.alloc(u8, object_len);
    defer alloc.free(object_bytes);
    @memset(object_bytes, 0);
    @memcpy(object_bytes[first_offset..][0..first_chunk.items.len], first_chunk.items);
    @memcpy(object_bytes[second_offset..][0..second_chunk.items.len], second_chunk.items);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object_bytes,
    };

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object_len,
        .row_count = 4,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{
            .{
                .ordinal = 0,
                .row_count = 2,
                .file_offset = first_offset,
                .total_byte_len = first_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "score"),
                    .file_offset = first_offset,
                    .compressed_len = first_chunk.items.len,
                    .uncompressed_len = first_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "double"),
                    .stats_min_f64 = 1.25,
                    .stats_max_f64 = 1.5,
                }}),
            },
            .{
                .ordinal = 1,
                .row_count = 2,
                .file_offset = second_offset,
                .total_byte_len = second_chunk.items.len,
                .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                    .column_id = try alloc.dupe(u8, "score"),
                    .file_offset = second_offset,
                    .compressed_len = second_chunk.items.len,
                    .uncompressed_len = second_chunk.items.len,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "double"),
                    .stats_min_f64 = 2.5,
                    .stats_max_f64 = 3.5,
                }}),
            },
        }),
    };
    try inventory.validate();

    const projection = [_][]const u8{"score"};
    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = inventory,
        .projected_columns = &projection,
        .predicate = .{
            .column = "score",
            .op = .eq_f64,
            .f64_value = 2.5,
        },
        .coalesce_options = .{},
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(f64, 2.5), result.rows[0].cells[0].value.?.f64);
    try std.testing.expectEqual(@as(u32, 1), result.rows[0].row_ref.external.row_group_ordinal);
}

test "parquet row-group predicate pruning bridges exact i64 and f64 statistics" {
    const i64_chunks = [_]external_source.ColumnChunk{.{
        .column_id = @constCast("amount"),
        .file_offset = 0,
        .compressed_len = 1,
        .stats_min_i64 = 10,
        .stats_max_i64 = 20,
    }};
    const i64_group = external_source.RowGroup{
        .ordinal = 0,
        .row_count = 1,
        .column_chunks = @constCast(i64_chunks[0..]),
    };
    try std.testing.expect(rowGroupMayMatchPredicate(i64_group, .{
        .column = "amount",
        .op = .eq_f64,
        .f64_value = 20.0,
    }));
    try std.testing.expect(!rowGroupMayMatchPredicate(i64_group, .{
        .column = "amount",
        .op = .eq_f64,
        .f64_value = 20.5,
    }));

    const f64_chunks = [_]external_source.ColumnChunk{.{
        .column_id = @constCast("score"),
        .file_offset = 0,
        .compressed_len = 1,
        .stats_min_f64 = 1.5,
        .stats_max_f64 = 2.5,
    }};
    const f64_group = external_source.RowGroup{
        .ordinal = 0,
        .row_count = 1,
        .column_chunks = @constCast(f64_chunks[0..]),
    };
    try std.testing.expect(rowGroupMayMatchPredicate(f64_group, .{
        .column = "score",
        .op = .eq_i64,
        .i64_value = 2,
    }));
    try std.testing.expect(!rowGroupMayMatchPredicate(f64_group, .{
        .column = "score",
        .op = .eq_i64,
        .i64_value = 3,
    }));
}

test "iceberg object range planner prunes files with partition equality metadata" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "12"),
        .schema_fingerprint = try alloc.dupe(u8, "iceberg-schema:7"),
        .files = try alloc.alloc(external_source.FileEntry, 2),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-east.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-east.parquet"),
        .version_id = try alloc.dupe(u8, "iceberg:v1:east"),
        .byte_len = 1024,
        .row_count = 2,
        .partition_values = try alloc.dupe(external_source.PartitionValue, &[_]external_source.PartitionValue{.{
            .column_id = try alloc.dupe(u8, "region"),
            .string_value = try alloc.dupe(u8, "us-east"),
        }}),
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 2,
            .file_offset = 100,
            .total_byte_len = 16,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 16,
                .uncompressed_len = 16,
                .encoding = try alloc.dupe(u8, "plain"),
                .physical_type = try alloc.dupe(u8, "int64"),
                .field_id = 1,
            }}),
        }}),
    };
    inventory.files[1] = .{
        .file_id = try alloc.dupe(u8, "part-west.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-west.parquet"),
        .version_id = try alloc.dupe(u8, "iceberg:v1:west"),
        .byte_len = 1024,
        .row_count = 2,
        .partition_values = try alloc.dupe(external_source.PartitionValue, &[_]external_source.PartitionValue{.{
            .column_id = try alloc.dupe(u8, "region"),
            .string_value = try alloc.dupe(u8, "us-west"),
        }}),
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 2,
            .file_offset = 100,
            .total_byte_len = 32,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{
                .{
                    .column_id = try alloc.dupe(u8, "amount"),
                    .file_offset = 100,
                    .compressed_len = 16,
                    .uncompressed_len = 16,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "int64"),
                    .field_id = 1,
                },
                .{
                    .column_id = try alloc.dupe(u8, "region"),
                    .file_offset = 116,
                    .compressed_len = 16,
                    .uncompressed_len = 16,
                    .encoding = try alloc.dupe(u8, "plain"),
                    .physical_type = try alloc.dupe(u8, "byte_array"),
                    .field_id = 2,
                },
            }),
        }}),
    };
    try inventory.validate();

    var plan = try planSupportedI64ObjectRangeRowGroupsForQueryAlloc(
        alloc,
        inventory,
        &[_][]const u8{ "amount", "region" },
        .{
            .column = "region",
            .op = .eq_bytes,
            .bytes_value = "us-west",
        },
    );
    defer plan.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
    try std.testing.expectEqualStrings("part-west.parquet", plan.row_groups[0].file_id);
}

test "iceberg object range planner requires projected field ids" {
    const alloc = std.testing.allocator;

    var chunks = [_]external_source.ColumnChunk{.{
        .column_id = @constCast("amount"),
        .file_offset = 100,
        .compressed_len = 16,
        .uncompressed_len = 16,
        .encoding = @constCast("plain"),
        .physical_type = @constCast("int64"),
    }};
    var row_groups = [_]external_source.RowGroup{.{
        .ordinal = 0,
        .row_count = 2,
        .file_offset = 100,
        .total_byte_len = 16,
        .column_chunks = chunks[0..],
    }};
    var files = [_]external_source.FileEntry{.{
        .file_id = @constCast("part-a.parquet"),
        .object_uri = @constCast("s3://bucket/events/part-a.parquet"),
        .version_id = @constCast("iceberg:v1:a"),
        .byte_len = 1024,
        .row_count = 2,
        .row_groups = row_groups[0..],
    }};
    const inventory = external_source.Inventory{
        .format = .iceberg,
        .source_id = @constCast("events"),
        .source_uri = @constCast("s3://bucket/events"),
        .snapshot_id = @constCast("12"),
        .schema_fingerprint = @constCast("iceberg-schema:7"),
        .files = files[0..],
    };
    const projection = [_][]const u8{"amount"};

    try std.testing.expectError(
        error.UnsupportedIcebergSchemaEvolution,
        planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &projection),
    );

    chunks[0].field_id = 1;
    var plan = try planSupportedI64ObjectRangeRowGroupsAlloc(alloc, inventory, &projection);
    defer plan.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), plan.row_groups.len);
    try std.testing.expectEqualStrings("part-a.parquet", plan.row_groups[0].file_id);
}

test "iceberg partition predicate pruning supports typed equality metadata" {
    const int_partition = external_source.PartitionValue{
        .column_id = @constCast("bucket_id"),
        .string_value = @constCast("42"),
    };
    try std.testing.expect(partitionMayMatchPredicate(int_partition, .{
        .column = "bucket_id",
        .op = .eq_i64,
        .i64_value = 42,
    }));
    try std.testing.expect(!partitionMayMatchPredicate(int_partition, .{
        .column = "bucket_id",
        .op = .eq_i64,
        .i64_value = 7,
    }));

    const bool_partition = external_source.PartitionValue{
        .column_id = @constCast("is_active"),
        .string_value = @constCast("true"),
    };
    try std.testing.expect(partitionMayMatchPredicate(bool_partition, .{
        .column = "is_active",
        .op = .eq_bool,
        .bool_value = true,
    }));
    try std.testing.expect(!partitionMayMatchPredicate(bool_partition, .{
        .column = "is_active",
        .op = .eq_bool,
        .bool_value = false,
    }));

    const transformed_partition = external_source.PartitionValue{
        .column_id = @constCast("bucket_id"),
        .string_value = @constCast("bucket-42"),
    };
    try std.testing.expect(partitionMayMatchPredicate(transformed_partition, .{
        .column = "bucket_id",
        .op = .eq_i64,
        .i64_value = 42,
    }));
}

test "parquet object range discovery reads footers and builds row group source" {
    const alloc = std.testing.allocator;

    const column_offset: usize = 100;
    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{ 10, 20, 30 });

    var object = std.ArrayListUnmanaged(u8).empty;
    defer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, column_offset);
    try object.appendSlice(alloc, chunk.items);
    const metadata_start = object.items.len;
    try appendSingleColumnFooterMetadata(
        &object,
        alloc,
        "amount",
        3,
        column_offset,
        chunk.items.len,
        chunk.items.len,
        0,
        0,
    );
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);

    const MemoryRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object.items,
    };

    var raw = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object.items.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projection = [_][]const u8{"amount"};
    var discovered = try discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        raw,
        &projection,
        16,
    );
    defer discovered.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 3), discovered.inventory.files[0].row_count);
    try std.testing.expectEqual(@as(usize, 1), discovered.row_group_plan.row_groups.len);
    try std.testing.expectEqualStrings("amount", discovered.row_group_plan.row_groups[0].projected_columns[0]);

    var source = try ObjectRangeRowGroupSource.init(range_reader.reader(), discovered.inventory, discovered.row_group_plan.row_groups);
    defer source.deinit(alloc);

    var result = try lake_rows.scanRowsAlloc(alloc, source.rowSource(), .{
        .projected_columns = &projection,
        .predicate = .{
            .column = "amount",
            .op = .eq_i64,
            .i64_value = 20,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].find("amount").?.value.?.i64);
    const row_ref = result.rows[0].row_ref.external;
    try std.testing.expectEqualStrings("part-a.parquet", row_ref.file_id);
    try std.testing.expectEqual(@as(u64, 1), row_ref.row_ordinal);
}

test "iceberg object range discovery enriches footer field ids" {
    const alloc = std.testing.allocator;

    const column_offset: usize = 100;
    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{ 10, 20, 30 });

    var object = std.ArrayListUnmanaged(u8).empty;
    defer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, column_offset);
    try object.appendSlice(alloc, chunk.items);
    const metadata_start = object.items.len;
    try appendSingleColumnFooterMetadataWithFieldId(
        &object,
        alloc,
        "amount",
        3,
        column_offset,
        chunk.items.len,
        chunk.items.len,
        0,
        0,
        7,
    );
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);

    const MemoryRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object.items,
    };

    var raw = external_source.Inventory{
        .format = .iceberg,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "iceberg-snapshot:12"),
        .schema_fingerprint = try alloc.dupe(u8, "iceberg-schema:7"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .version_id = try alloc.dupe(u8, "iceberg:v1:a"),
        .byte_len = object.items.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projection = [_][]const u8{"amount"};
    var discovered = try discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        raw,
        &projection,
        16,
    );
    defer discovered.deinit(alloc);

    try std.testing.expectEqual(external_source.Format.iceberg, discovered.inventory.format);
    try std.testing.expectEqual(@as(u64, 3), discovered.inventory.files[0].row_count);
    try std.testing.expectEqual(@as(?i32, 7), discovered.inventory.files[0].row_groups[0].column_chunks[0].field_id);
    try std.testing.expectEqual(@as(usize, 1), discovered.row_group_plan.row_groups.len);

    var source = try ObjectRangeRowGroupSource.init(range_reader.reader(), discovered.inventory, discovered.row_group_plan.row_groups);
    defer source.deinit(alloc);
    try std.testing.expectEqual(rowsource.SourceKind.external_iceberg, source.rowSource().kind);
}

test "parquet test object builder supports multi-column footer discovery" {
    const alloc = std.testing.allocator;

    const amount_values = [_]i64{ 10, 20, 30 };
    const tenant_values = [_]i64{ 7, 8, 7 };
    const columns = [_]TestPlainI64Column{
        .{ .column_id = "amount", .values = &amount_values },
        .{ .column_id = "tenant", .values = &tenant_values },
    };
    const object = try buildTestPlainI64ParquetObjectAlloc(alloc, &columns);
    defer alloc.free(object);

    const MemoryRangeReader = struct {
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try std.testing.expectEqualStrings("bucket", bucket);
            try std.testing.expectEqualStrings("events/part-a.parquet", key);
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{ .body = object };

    var raw = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projected = [_][]const u8{"amount"};
    const scan_columns = [_][]const u8{ "amount", "tenant" };
    var discovered = try discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        raw,
        &scan_columns,
        16,
    );
    defer discovered.deinit(alloc);

    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = discovered.inventory,
        .projected_columns = &projected,
        .predicate = .{
            .column = "tenant",
            .op = .eq_i64,
            .i64_value = 8,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 1), result.rows.len);
    try std.testing.expectEqual(@as(usize, 1), result.rows[0].cells.len);
    try std.testing.expectEqualStrings("amount", result.rows[0].cells[0].name);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
}

test "parquet object range discovery scans dictionary byte array predicates" {
    const alloc = std.testing.allocator;

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI64DataPage(&amount_chunk, alloc, &[_]i64{ 10, 20, 30 });
    var tenant_chunk = std.ArrayListUnmanaged(u8).empty;
    defer tenant_chunk.deinit(alloc);
    try appendPlainByteArrayDictionaryPage(&tenant_chunk, alloc, &[_][]const u8{ "t1", "t2" });
    try appendDictionaryI64DataPage(&tenant_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var object = std.ArrayListUnmanaged(u8).empty;
    defer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, 100);
    const amount_offset = object.items.len;
    try object.appendSlice(alloc, amount_chunk.items);
    const tenant_offset = object.items.len;
    try object.appendSlice(alloc, tenant_chunk.items);

    const footers = [_]TestColumnFooter{
        .{
            .column_id = "amount",
            .column_offset = amount_offset,
            .compressed_len = amount_chunk.items.len,
            .uncompressed_len = amount_chunk.items.len,
            .physical_type = 2,
        },
        .{
            .column_id = "tenant",
            .column_offset = tenant_offset,
            .compressed_len = tenant_chunk.items.len,
            .uncompressed_len = tenant_chunk.items.len,
            .physical_type = 6,
            .encoding = 8,
        },
    };
    const metadata_start = object.items.len;
    try appendPlainI64FooterMetadata(&object, alloc, 3, &footers);
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);

    const MemoryRangeReader = struct {
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try std.testing.expectEqualStrings("bucket", bucket);
            try std.testing.expectEqualStrings("events/part-a.parquet", key);
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{ .body = object.items };

    var raw = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object.items.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projected = [_][]const u8{"amount"};
    const scan_columns = [_][]const u8{ "amount", "tenant" };
    var discovered = try discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        raw,
        &scan_columns,
        16,
    );
    defer discovered.deinit(alloc);
    try std.testing.expectEqualStrings("int64", discovered.inventory.files[0].row_groups[0].column_chunks[0].physical_type);
    try std.testing.expectEqualStrings("byte_array", discovered.inventory.files[0].row_groups[0].column_chunks[1].physical_type);

    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = discovered.inventory,
        .projected_columns = &projected,
        .predicate = .{
            .column = "tenant",
            .op = .eq_bytes,
            .bytes_value = "t2",
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(i64, 30), result.rows[1].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
    try std.testing.expectEqual(@as(u64, 2), result.rows[1].row_ref.external.row_ordinal);
}

test "parquet object range discovery scans int32 predicates" {
    const alloc = std.testing.allocator;

    var amount_chunk = std.ArrayListUnmanaged(u8).empty;
    defer amount_chunk.deinit(alloc);
    try appendPlainI32DataPage(&amount_chunk, alloc, &[_]i32{ 10, 20, 30 });
    var rank_chunk = std.ArrayListUnmanaged(u8).empty;
    defer rank_chunk.deinit(alloc);
    try appendPlainI32DictionaryPage(&rank_chunk, alloc, &[_]i32{ 1, 2 });
    try appendDictionaryI64DataPage(&rank_chunk, alloc, 3, 1, &[_]u8{ 3, 0b00000110 });

    var object = std.ArrayListUnmanaged(u8).empty;
    defer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, 100);
    const amount_offset = object.items.len;
    try object.appendSlice(alloc, amount_chunk.items);
    const rank_offset = object.items.len;
    try object.appendSlice(alloc, rank_chunk.items);

    const footers = [_]TestColumnFooter{
        .{
            .column_id = "amount",
            .column_offset = amount_offset,
            .compressed_len = amount_chunk.items.len,
            .uncompressed_len = amount_chunk.items.len,
            .physical_type = 1,
        },
        .{
            .column_id = "rank",
            .column_offset = rank_offset,
            .compressed_len = rank_chunk.items.len,
            .uncompressed_len = rank_chunk.items.len,
            .physical_type = 1,
            .encoding = 8,
        },
    };
    const metadata_start = object.items.len;
    try appendPlainI64FooterMetadata(&object, alloc, 3, &footers);
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);

    const MemoryRangeReader = struct {
        body: []const u8,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            try std.testing.expectEqualStrings("bucket", bucket);
            try std.testing.expectEqualStrings("events/part-a.parquet", key);
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = MemoryRangeReader{ .body = object.items };

    var raw = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object.items.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projected = [_][]const u8{"amount"};
    const scan_columns = [_][]const u8{ "amount", "rank" };
    var discovered = try discoverSupportedI64ObjectRangeRowGroupsFromFootersAlloc(
        alloc,
        range_reader.reader(),
        raw,
        &scan_columns,
        16,
    );
    defer discovered.deinit(alloc);
    try std.testing.expectEqualStrings("int32", discovered.inventory.files[0].row_groups[0].column_chunks[0].physical_type);
    try std.testing.expectEqualStrings("int32", discovered.inventory.files[0].row_groups[0].column_chunks[1].physical_type);

    var result = try querySupportedI64ObjectRangeRowsAlloc(alloc, .{
        .binding = .{
            .table_id = "events",
            .format = .parquet,
            .source_uri = "s3://bucket/events",
            .snapshot_mode = .{ .object_version_digest = "sha256:objects" },
            .schema_fingerprint = "schema-v1",
        },
        .reader = range_reader.reader(),
        .inventory = discovered.inventory,
        .projected_columns = &projected,
        .predicate = .{
            .column = "rank",
            .op = .eq_i64,
            .i64_value = 2,
        },
    });
    defer result.deinit(alloc);

    try std.testing.expectEqual(@as(usize, 2), result.rows.len);
    try std.testing.expectEqual(@as(i64, 20), result.rows[0].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(i64, 30), result.rows[1].cells[0].value.?.i64);
    try std.testing.expectEqual(@as(u64, 1), result.rows[0].row_ref.external.row_ordinal);
    try std.testing.expectEqual(@as(u64, 2), result.rows[1].row_ref.external.row_ordinal);
}

test "parquet object range cache reuses footer discovery reads" {
    const alloc = std.testing.allocator;

    const column_offset: usize = 100;
    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{ 10, 20, 30 });

    var object = std.ArrayListUnmanaged(u8).empty;
    defer object.deinit(alloc);
    try object.appendNTimes(alloc, 0, column_offset);
    try object.appendSlice(alloc, chunk.items);
    const metadata_start = object.items.len;
    try appendSingleColumnFooterMetadata(
        &object,
        alloc,
        "amount",
        3,
        column_offset,
        chunk.items.len,
        chunk.items.len,
        0,
        0,
    );
    const metadata_len = object.items.len - metadata_start;
    try appendParquetTrailer(&object, alloc, metadata_len);

    const CountingRangeReader = struct {
        bucket: []const u8,
        key: []const u8,
        body: []const u8,
        read_count: usize = 0,

        fn reader(self: *@This()) ObjectRangeReader {
            return .{
                .ctx = self,
                .read_range_alloc = readRangeAlloc,
            };
        }

        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (!std.mem.eql(u8, self.bucket, bucket)) return error.ObjectNotFound;
            if (!std.mem.eql(u8, self.key, key)) return error.ObjectNotFound;
            const start: usize = std.math.cast(usize, offset) orelse return error.InvalidLakeRangeRead;
            if (start > self.body.len or len > self.body.len - start) return error.InvalidLakeRangeRead;
            self.read_count += 1;
            return try a.dupe(u8, self.body[start..][0..len]);
        }
    };
    var range_reader = CountingRangeReader{
        .bucket = "bucket",
        .key = "events/part-a.parquet",
        .body = object.items,
    };

    var cache = ObjectRangeCache{};
    defer cache.deinit(alloc);

    var raw = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer raw.deinit(alloc);
    raw.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = object.items.len,
        .row_count = 0,
        .row_groups = &.{},
    };
    try raw.validate();

    const projection = [_][]const u8{"amount"};
    var first = try discoverSupportedI64ObjectRangeRowGroupsFromCachedFootersAlloc(
        alloc,
        range_reader.reader(),
        &cache,
        raw,
        &projection,
        16,
    );
    defer first.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 2), range_reader.read_count);

    var second = try discoverSupportedI64ObjectRangeRowGroupsFromCachedFootersAlloc(
        alloc,
        range_reader.reader(),
        &cache,
        raw,
        &projection,
        16,
    );
    defer second.deinit(alloc);

    const stats = cache.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 2), range_reader.read_count);
    try std.testing.expectEqual(@as(usize, 2), stats.misses);
    try std.testing.expectEqual(@as(usize, 2), stats.hits);
    try std.testing.expectEqual(@as(u64, 3), second.inventory.files[0].row_count);
    try std.testing.expectEqual(@as(usize, 1), second.row_group_plan.row_groups.len);
}

test "parquet row group batch rejects mismatched decoded row counts" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1024,
        .row_count = 2,
        .row_groups = try alloc.dupe(external_source.RowGroup, &[_]external_source.RowGroup{.{
            .ordinal = 0,
            .row_count = 2,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &[_]external_source.ColumnChunk{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 100,
                .compressed_len = 24,
            }}),
        }}),
    };

    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &[_]i64{ 10, 20, 30 });

    try std.testing.expectError(error.ParquetRowGroupRowCountMismatch, buildRequiredPlainI64RowGroupBatchAlloc(
        alloc,
        inventory,
        "part-a.parquet",
        0,
        &[_]ColumnChunkInput{.{ .column_id = "amount", .bytes = chunk.items }},
    ));
}

test "parquet row group materialization rejects oversized batches before decoding" {
    const alloc = std.testing.allocator;
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 1,
        .row_count = 11,
        .row_groups = try alloc.alloc(external_source.RowGroup, 1),
    };
    inventory.files[0].row_groups[0] = .{
        .ordinal = 0,
        .row_count = 11,
        .file_offset = 0,
        .total_byte_len = 1,
        .column_chunks = try alloc.alloc(external_source.ColumnChunk, 1),
    };
    inventory.files[0].row_groups[0].column_chunks[0] = .{
        .column_id = try alloc.dupe(u8, "amount"),
        .file_offset = 0,
        .compressed_len = 1,
    };

    try std.testing.expectError(error.ParquetRowGroupTooLarge, buildSupportedI64RowGroupBatchAllocWithLimits(
        alloc,
        inventory,
        "part-a.parquet",
        0,
        &.{.{ .column_id = "amount", .bytes = "x" }},
        .{ .max_rows = 10 },
    ));
}

test "parquet row group preflight bounds cumulative decoded page bytes" {
    const alloc = std.testing.allocator;
    var chunk = std.ArrayListUnmanaged(u8).empty;
    defer chunk.deinit(alloc);
    try appendPlainI64DataPage(&chunk, alloc, &.{1});
    try appendPlainI64DataPage(&chunk, alloc, &.{2});

    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = chunk.items.len,
        .row_count = 2,
        .row_groups = try alloc.dupe(external_source.RowGroup, &.{.{
            .ordinal = 0,
            .row_count = 2,
            .file_offset = 0,
            .total_byte_len = chunk.items.len,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &.{.{
                .column_id = try alloc.dupe(u8, "amount"),
                .file_offset = 0,
                .compressed_len = chunk.items.len,
            }}),
        }}),
    };

    try std.testing.expectError(error.ParquetRowGroupTooLarge, buildSupportedI64RowGroupBatchAllocWithLimits(
        alloc,
        inventory,
        "part-a.parquet",
        0,
        &.{.{ .column_id = "amount", .bytes = chunk.items }},
        .{ .max_decoded_bytes = 8 },
    ));
}

test "parquet row group rejects cumulative object input before reads" {
    const alloc = std.testing.allocator;
    const CountingReader = struct {
        calls: usize = 0,
        fn readRangeAlloc(
            ctx: *anyopaque,
            a: Allocator,
            bucket: []const u8,
            key: []const u8,
            offset: u64,
            len: usize,
        ) ![]u8 {
            _ = bucket;
            _ = key;
            _ = offset;
            const self: *@This() = @ptrCast(@alignCast(ctx));
            self.calls += 1;
            return try a.alloc(u8, len);
        }
    };
    var reader_impl = CountingReader{};
    const reader = ObjectRangeReader{ .ctx = &reader_impl, .read_range_alloc = CountingReader.readRangeAlloc };
    var inventory = external_source.Inventory{
        .format = .parquet,
        .source_id = try alloc.dupe(u8, "events"),
        .source_uri = try alloc.dupe(u8, "s3://bucket/events"),
        .snapshot_id = try alloc.dupe(u8, "sha256:objects"),
        .schema_fingerprint = try alloc.dupe(u8, "schema-v1"),
        .files = try alloc.alloc(external_source.FileEntry, 1),
    };
    defer inventory.deinit(alloc);
    inventory.files[0] = .{
        .file_id = try alloc.dupe(u8, "part-a.parquet"),
        .object_uri = try alloc.dupe(u8, "s3://bucket/events/part-a.parquet"),
        .etag = try alloc.dupe(u8, "etag-a"),
        .byte_len = 2,
        .row_count = 1,
        .row_groups = try alloc.dupe(external_source.RowGroup, &.{.{
            .ordinal = 0,
            .row_count = 1,
            .file_offset = 0,
            .total_byte_len = 2,
            .column_chunks = try alloc.dupe(external_source.ColumnChunk, &.{
                .{ .column_id = try alloc.dupe(u8, "a"), .file_offset = 0, .compressed_len = 1 },
                .{ .column_id = try alloc.dupe(u8, "b"), .file_offset = 1, .compressed_len = 1 },
            }),
        }}),
    };

    try std.testing.expectError(error.ParquetRowGroupTooLarge, buildSupportedI64RowGroupBatchFromObjectRangeReaderAllocWithLimits(
        alloc,
        reader,
        inventory,
        "part-a.parquet",
        0,
        &.{ "a", "b" },
        .{ .max_input_bytes = 1 },
    ));
    try std.testing.expectEqual(@as(usize, 0), reader_impl.calls);
}

test "parquet page cursor reuses decoded dictionaries aligns nullable columns and prefetches exact pages" {
    const a = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try appendPlainI64DictionaryPage(&bytes, a, &.{ 10, 20 });
    const first_start = bytes.items.len;
    for (0..8) |_| try appendDictionaryI64DataPage(&bytes, a, 3, 1, &.{ 3, 0b00000110 });
    const amount_end = bytes.items.len;
    const amount_page_len = (amount_end - first_start) / 8;
    try appendPlainByteArrayDictionaryPage(&bytes, a, &.{ "alpha", "beta" });
    for (0..3) |index| try appendDictionaryI64DataPage(&bytes, a, 8, 1, &.{ 16, @intCast(index % 2) });
    const tenant_end = bytes.items.len;
    try appendPlainI64DictionaryPage(&bytes, a, &.{ 10, 20 });
    const optional_start = bytes.items.len;
    for (0..8) |_| try appendOptionalDictionaryI64DataPageV2(&bytes, a, &.{ 0, null, 1 }, 1, &.{ 3, 0b00000010 });
    const optional_page_len = (bytes.items.len - optional_start) / 8;
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("amount"), .file_offset = 0, .compressed_len = amount_end, .uncompressed_len = amount_end, .physical_type = @constCast("int64"), .encoding = @constCast("rle_dictionary") },
        .{ .column_id = @constCast("tenant"), .file_offset = amount_end, .compressed_len = tenant_end - amount_end, .uncompressed_len = tenant_end - amount_end, .physical_type = @constCast("byte_array"), .encoding = @constCast("rle_dictionary") },
        .{ .column_id = @constCast("optional"), .file_offset = tenant_end, .compressed_len = bytes.items.len - tenant_end, .uncompressed_len = bytes.items.len - tenant_end, .physical_type = @constCast("int64"), .encoding = @constCast("rle_dictionary"), .nullable = true },
    };
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 24, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 24, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const shared = @import("lake_serving_cache.zig");
    var cache = shared.Cache.init(a);
    defer cache.deinit();
    var reader: shared.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(client), .scope = @splat(0), .context = .{ .io = std.testing.io } };
    var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &.{ "amount", "tenant", "optional" }, .{});
    defer cursor.deinit();
    defer reader.drain(true);
    cursor.shared_reader = &reader;
    var position: usize = 0;
    var dictionary_address: usize = 0;
    while (true) {
        reader.drain(false);
        const batch = (try cursor.next()) orelse break;
        const address = @intFromPtr(batch.columns[1].values.dictionary_bytes.values.ptr);
        if (position == 0) dictionary_address = address;
        try std.testing.expectEqual(dictionary_address, address);
        try std.testing.expectEqual(address, @intFromPtr(cursor.columns[1].dictionary_lease.?.item.payload.dictionary.bytes.ptr));
        if (position == 0) {
            try std.testing.expect(reader.prefetch_bytes >= amount_page_len + optional_page_len);
            try std.testing.expect(reader.prefetch_bytes <= bytes.items.len);
        }
        for (0..batch.rowCount()) |index| {
            try std.testing.expectEqual(@as(u64, position), batch.rowRef(index).external.row_ordinal);
            try std.testing.expectEqual(@as(i64, if (position % 3 == 0) 10 else 20), try batch.columns[0].integerAt(index));
            try std.testing.expectEqualStrings(if ((position / 8) % 2 == 0) "alpha" else "beta", batch.columns[1].values.dictionary_bytes.at(index));
            try std.testing.expectEqual(position % 3 == 1, batch.columns[2].nulls.bytes[index] != 0);
            if (position % 3 != 1) try std.testing.expectEqual(@as(i64, if (position % 3 == 0) 10 else 20), try batch.columns[2].integerAt(index));
            position += 1;
        }
    }
    try std.testing.expectEqual(@as(usize, 24), position);
    try std.testing.expectEqual(@as(usize, 3), cursor.dictionary_decodes);
    try std.testing.expectEqual(@as(usize, 19), cursor.pages_decoded);
    try std.testing.expect(cache.snapshot().hits >= 19);

    // Without decoded-cache publication, the cursor itself owns the dictionary
    // and pages borrow it instead of duplicating all entries for each page.
    var uncached = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &.{ "amount", "tenant", "optional" }, .{});
    defer uncached.deinit();
    const first = (try uncached.next()).?;
    const amount_dictionary = @intFromPtr(first.columns[0].values.dictionary_i64.values.ptr);
    try std.testing.expectEqual(amount_dictionary, @intFromPtr(uncached.columns[0].dictionary.?.i64.ptr));
    const second = (try uncached.next()).?;
    try std.testing.expectEqual(amount_dictionary, @intFromPtr(second.columns[0].values.dictionary_i64.values.ptr));
}

/// Benchmark fixture helpers are excluded from production builds.
pub const RefinementBenchmark = if (@import("builtin").is_test) struct {
    pub fn dictionary(io: std.Io, count: usize, cached: bool) !struct { ns: i96, peak: usize, checksum: i64 } {
        const a = std.testing.allocator;
        var values: [4096]i64 = undefined;
        for (&values, 0..) |*value, index| value.* = @intCast(index + 1);
        var encoded_dictionary: std.ArrayList(u8) = .empty;
        defer encoded_dictionary.deinit(a);
        try appendPlainI64DictionaryPage(&encoded_dictionary, a, &values);
        var data: std.ArrayList(u8) = .empty;
        defer data.deinit(a);
        try appendDictionaryI64DataPage(&data, a, 512, 12, &.{ 128, 8, 0, 0 });
        const combined = try std.mem.concat(a, u8, &.{ encoded_dictionary.items, data.items });
        defer a.free(combined);
        var budget: @import("../../sql/memory_budget.zig") = .{ .backing = a, .limit = 1024 * 1024 };
        var decoded: ?[]i64 = null;
        defer if (decoded) |owned| budget.allocator().free(owned);
        const start = std.Io.Clock.now(.awake, io).nanoseconds;
        if (cached) {
            const header = try parquet_page.parsePageHeader(encoded_dictionary.items);
            decoded = try parquet_page.decodePlainI64DictionaryPageAlloc(budget.allocator(), header.header, encoded_dictionary.items[header.header_len..]);
        }
        var checksum: i64 = 0;
        for (0..count / 512) |_| {
            const output = if (decoded) |borrowed| try parquet_page.scanDictionaryI64ColumnChunkAllocCached(budget.allocator(), data.items, .uncompressed, borrowed) else try parquet_page.scanDictionaryI64ColumnChunkAlloc(budget.allocator(), combined, .uncompressed);
            defer budget.allocator().free(output);
            for (output) |value| checksum += value;
        }
        return .{ .ns = std.Io.Clock.now(.awake, io).nanoseconds - start, .peak = budget.peak, .checksum = checksum };
    }
} else void;

test "parquet exact decimal128 cached binary dictionaries preserve nulls and 38 digit values" {
    const a = std.testing.allocator;
    var positive: [16]u8 = undefined;
    var negative: [16]u8 = undefined;
    const n: i128 = 99999999999999999999999999999999999999;
    std.mem.writeInt(i128, &positive, n, .big);
    std.mem.writeInt(i128, &negative, -n, .big);
    var entries = [_][]u8{ &positive, &negative };
    const dictionary: parquet_page.Dictionary = .{ .bytes = &entries };
    var page: std.ArrayListUnmanaged(u8) = .empty;
    defer page.deinit(a);
    try appendOptionalDictionaryI64DataPageV2(&page, a, &.{ 0, null, 1 }, 1, &.{ 3, 0b10 });
    for ([_]DecimalPhysical{ .byte_array, .fixed_len_byte_array }) |physical| {
        var decoded = try scanDecimalAsStringsAlloc(a, page.items, .uncompressed, .{ .physical = physical, .nullable = true, .dictionary = true, .type_length = 16, .precision = 38, .scale = 2 }, &dictionary);
        defer decoded.deinit(a);
        try std.testing.expectEqualStrings("999999999999999999999999999999999999.99", decoded.values[0]);
        try std.testing.expectEqualStrings("-999999999999999999999999999999999999.99", decoded.values[2]);
        try std.testing.expectEqualSlices(u8, &.{ 0, 1, 0 }, decoded.nulls);
    }
}

test "external lake speculative page prefetch defers errors and preserves request cancellation" {
    const a = std.testing.allocator;
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    defer bytes.deinit(a);
    try appendPlainI64DataPage(&bytes, a, &.{1});
    const next_offset: u64 = bytes.items.len;
    const values: [32]i64 = @splat(2);
    try appendPlainI64DataPage(&bytes, a, &values);
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    var chunks = [_]external_source.ColumnChunk{.{ .column_id = @constCast("n"), .file_offset = 0, .compressed_len = bytes.items.len, .uncompressed_len = bytes.items.len, .physical_type = @constCast("int64"), .encoding = @constCast("plain") }};
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 33, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 33, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const shared = @import("lake_serving_cache.zig");
    const Mode = enum { disabled, budget, provider, canceled, expired };
    const Fault = struct {
        base: storage.ObjectStorage,
        offset: u64,
        mode: Mode,
        signal: std.atomic.Value(bool) = .init(false),
        vtable: storage.ObjectStorage.VTable,
        fn iface(self: *@This()) storage.ObjectStorage {
            self.vtable.get_object = get;
            return .{ .allocator = self.base.allocator, .ptr = self, .vtable = &self.vtable };
        }
        fn get(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (options.range) |range| if (range.offset == self.offset) switch (self.mode) {
                .provider => return error.ProviderUnavailable,
                .canceled => {
                    self.signal.store(true, .release);
                    return error.Canceled;
                },
                .expired => {
                    return error.ProviderUnavailable;
                },
                else => {},
            };
            var base = self.base;
            base.allocator = alloc;
            return base.getObject(bucket, key, options);
        }
    };
    for ([_]Mode{ .disabled, .budget, .provider, .canceled, .expired }) |mode| {
        var cache = shared.Cache.init(a);
        defer cache.deinit();
        var fault: Fault = .{ .base = client, .offset = next_offset, .mode = mode, .vtable = client.vtable.* };
        var reader: shared.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(fault.iface()), .scope = @splat(0), .context = .{ .io = std.testing.io, .cancellation = storage.CancellationToken.fromAtomic(&fault.signal) } };
        defer reader.drain(true);
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &.{"n"}, .{ .max_input_bytes = if (mode == .disabled or mode == .budget) 128 else 4096 });
        defer cursor.deinit();
        if (mode != .disabled) cursor.shared_reader = &reader;
        // Header discovery runs asynchronously. Cancellation may arrive in
        // this pull or the following pull, but must never be swallowed.
        const first = cursor.next() catch |err| {
            if (mode != .canceled) return err;
            try std.testing.expectEqual(error.Canceled, err);
            continue;
        };
        const batch = first.?;
        if (mode == .canceled or mode == .expired) {
            reader.drain(false);
            if (mode == .expired) reader.context.deadline_ns = 0;
            try std.testing.expectError(if (mode == .canceled) error.Canceled else error.DeadlineExceeded, cursor.next());
            continue;
        }
        try std.testing.expectEqual(@as(i64, 1), batch.columns[0].values.i64[0]);
        try std.testing.expectEqual(@as(usize, 1), cursor.pages_decoded);
        try std.testing.expectError(if (mode == .provider) error.ProviderUnavailable else error.ParquetPageTooLarge, cursor.next());
    }
}

fn cacheKeyProtected(key: []const u8) bool {
    const lane = cacheLaneFromObjectRangeCacheKey(key) orelse return false;
    return lane == .metadata or lane == .serving_sidecar;
}

/// Recover only bounded key provenance for eviction priority. Payload
/// integrity is still verified by readAlloc before bytes can serve a query.
fn persistentCachedKeyProtected(io: std.Io, a: Allocator, dir: std.Io.Dir, filename: []const u8, maximum: usize) !bool {
    var file = try dir.openFile(io, filename, .{});
    defer file.close(io);
    var prefix: [persistent_object_range_cache_magic.len + 4]u8 = undefined;
    if (try file.readPositionalAll(io, &prefix, 0) != prefix.len) return false;
    if (!std.mem.eql(u8, prefix[0..persistent_object_range_cache_magic.len], persistent_object_range_cache_magic)) return false;
    const length = std.mem.readInt(u32, prefix[persistent_object_range_cache_magic.len..][0..4], .little);
    if (length > maximum) return false;
    const key = try a.alloc(u8, length);
    defer a.free(key);
    if (try file.readPositionalAll(io, key, prefix.len) != length) return false;
    const digest = try objectRangeCacheKeyDigestHexAlloc(a, key);
    defer a.free(digest);
    if (!std.mem.eql(u8, digest, filename)) return false;
    return cacheKeyProtected(key);
}

test "lake persistent cache protects metadata through scan pressure and restart" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/protected-cache", .{tmp.sub_path});
    defer a.free(root);
    const policy: PersistentObjectRangeCachePolicy = .{ .max_entries = 2, .max_total_bytes = 8192 };
    const footer = "lake-range:v2:purpose=parquet_footer:identity=metadata";
    {
        var disk = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer disk.deinit();
        try std.testing.expectEqual(PersistentObjectRangeCacheEnqueueResult.enqueued, disk.enqueueWrite(footer, "meta"));
        disk.flush();
        _ = disk.enqueueWrite("scan-1", "data");
        disk.flush();
        _ = disk.enqueueWrite("scan-2", "more");
        disk.flush();
        const bytes = (try disk.readAlloc(a, footer, 4)).?;
        defer a.free(bytes);
        try std.testing.expectEqualStrings("meta", bytes);
        try std.testing.expect((try disk.readAlloc(a, "scan-1", 4)) == null);
        try std.testing.expect(disk.statsSnapshot().protected_stored_bytes > 0);
    }
    {
        var disk = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer disk.deinit();
        try std.testing.expect(disk.statsSnapshot().protected_stored_bytes > 0);
        _ = disk.enqueueWrite("scan-3", "next");
        disk.flush();
        const bytes = (try disk.readAlloc(a, footer, 4)).?;
        defer a.free(bytes);
        try std.testing.expectEqualStrings("meta", bytes);
        try std.testing.expectEqual(@as(usize, 2), disk.statsSnapshot().entries);
    }
}

test "lake persistent cache holds one root owner until shutdown" {
    const a = std.testing.allocator;
    var io_impl = std.Io.Threaded.init(a, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/owned-cache", .{tmp.sub_path});
    defer a.free(root);
    {
        var owner = try PersistentObjectRangeCache.init(io, root);
        defer owner.deinit();
        try std.testing.expectError(error.WouldBlock, PersistentObjectRangeCache.init(io, root));
        _ = owner.enqueueWrite("key", "bytes");
    }
    var successor = try PersistentObjectRangeCache.init(io, root);
    defer successor.deinit();
    const bytes = (try successor.readAlloc(a, "key", 5)).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("bytes", bytes);
}

test "external lake projected pages reuse header payload and survive restart without provider reads" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/projected-restart", .{tmp.sub_path});
    defer a.free(root);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    for (0..4) |_| try appendPlainI64DataPage(&bytes, a, &.{ 10, 20 });
    const amount_end = bytes.items.len;
    // Unselected body data must never be pulled into the projected read.
    try bytes.appendNTimes(a, 'x', 512 * 1024);
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    const Provider = struct {
        base: storage.ObjectStorage,
        calls: usize = 0,
        bytes: usize = 0,
        fail: bool = false,
        vtable: storage.ObjectStorage.VTable,
        fn get(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.fail) return error.ProviderUnavailable;
            var base = self.base;
            base.allocator = alloc;
            const result = try base.getObject(bucket, key, options);
            self.bytes += result.body.len;
            return result;
        }
    };
    var provider: Provider = .{ .base = client, .vtable = client.vtable.* };
    provider.vtable.get_object = Provider.get;
    const base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(.{ .allocator = a, .ptr = &provider, .vtable = &provider.vtable });
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("amount"), .file_offset = 0, .compressed_len = amount_end, .uncompressed_len = amount_end, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
        .{ .column_id = @constCast("body"), .file_offset = amount_end, .compressed_len = bytes.items.len - amount_end, .uncompressed_len = bytes.items.len - amount_end, .physical_type = @constCast("byte_array"), .encoding = @constCast("plain") },
    };
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 8, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 8, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const shared = @import("lake_serving_cache.zig");
    for (0..2) |restart| {
        var cache = shared.Cache.initWithPersistence(a, null, .plaintext);
        defer cache.deinit();
        try cache.ensurePersistent(io, root, .{}, .{});
        var reader: shared.Reader = .{ .cache = &cache, .base = base, .scope = @splat(0), .context = .{ .io = io } };
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &.{"amount"}, .{});
        defer cursor.deinit();
        var rows: usize = 0;
        while (try cursor.next()) |batch| {
            for (0..batch.rowCount()) |index| {
                try std.testing.expectEqual(@as(i64, if (rows % 2 == 0) 10 else 20), try batch.columns[0].integerAt(index));
                rows += 1;
            }
        }
        try std.testing.expectEqual(@as(usize, 8), rows);
        try std.testing.expectEqual(@as(usize, 4), provider.calls);
        try std.testing.expect(provider.bytes < 4 * amount_end);
        try std.testing.expect(provider.bytes < 512 * 1024);
        if (restart == 0) {
            try std.testing.expectEqual(@as(u64, 4), cache.snapshot().provider_reads);
        } else {
            try std.testing.expectEqual(@as(u64, 0), cache.snapshot().provider_reads);
            try std.testing.expectEqual(@as(u64, 4), cache.snapshot().disk_hits);
        }
        provider.fail = true;
    }
}

test "lake persistent cache exposes publication failures and recovers the write worker" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const native_io = threaded.io();
    const Fault = struct {
        var fail: std.atomic.Value(bool) = .init(true);
        var original: @TypeOf(std.testing.io.vtable.dirRename) = undefined;
        fn rename(raw: ?*anyopaque, old_dir: std.Io.Dir, old_path: []const u8, new_dir: std.Io.Dir, new_path: []const u8) std.Io.Dir.RenameError!void {
            if (fail.load(.acquire)) return error.AccessDenied;
            return original(raw, old_dir, old_path, new_dir, new_path);
        }
    };
    Fault.fail.store(true, .release);
    Fault.original = native_io.vtable.dirRename;
    var vtable = native_io.vtable.*;
    vtable.dirRename = Fault.rename;
    const io: std.Io = .{ .userdata = native_io.userdata, .vtable = &vtable };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/write-failure", .{tmp.sub_path});
    defer a.free(root);
    var disk = try PersistentObjectRangeCache.init(io, root);
    defer disk.deinit();
    try std.testing.expectEqual(.enqueued, disk.enqueueWrite("key", "data"));
    disk.flush();
    const failed = disk.statsSnapshot();
    try std.testing.expectEqual(@as(usize, 1), failed.write_errors);
    try std.testing.expectEqualStrings("AccessDenied", failed.last_write_error.?);
    try std.testing.expectEqual(@as(usize, 0), failed.queued_entries);
    try std.testing.expectEqual(@as(usize, 0), failed.entries);
    Fault.fail.store(false, .release);
    try std.testing.expectEqual(.enqueued, disk.enqueueWrite("key", "data"));
    disk.flush();
    try std.testing.expectEqual(@as(usize, 1), disk.statsSnapshot().writes_completed);
    const restored = (try disk.readAlloc(a, "key", 4)).?;
    defer a.free(restored);
    try std.testing.expectEqualStrings("data", restored);
}

test "lake persistent cache recovery preserves priority when capacity shrinks" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const footer = "lake-range:v2:purpose=parquet_footer:identity=older-footer";
    for ([_]bool{ false, true }) |entries| {
        const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/shrink-{s}", .{ tmp.sub_path, if (entries) "entries" else "bytes" });
        defer a.free(root);
        var policy: PersistentObjectRangeCachePolicy = .{ .max_entries = 4, .max_total_bytes = 8192 };
        {
            var disk = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
            defer disk.deinit();
            _ = disk.enqueueWrite(footer, "meta");
            disk.flush();
            _ = disk.enqueueWrite("newer-scan-1", "data");
            disk.flush();
            _ = disk.enqueueWrite("newer-scan-2", "more");
            disk.flush();
        }
        if (entries) policy.max_entries = 1 else policy.max_total_bytes = 180;
        var disk = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer disk.deinit();
        const bytes = (try disk.readAlloc(a, footer, 4)).?;
        defer a.free(bytes);
        try std.testing.expectEqualStrings("meta", bytes);
        try std.testing.expect(disk.statsSnapshot().stored_bytes <= policy.max_total_bytes);
        try std.testing.expect(disk.statsSnapshot().entries <= policy.max_entries);
        if (entries) try std.testing.expect((try disk.readAlloc(a, "newer-scan-2", 4)) == null);
    }
}

test "external lake compact Parquet wide pages retain columns without duplicate row identities" {
    const a = std.testing.allocator;
    const row_count = 145186;
    const values = try a.alloc(i64, row_count);
    defer a.free(values);
    for (values, 0..) |*value, index| value.* = @intCast(index);
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    var chunks: [12]external_source.ColumnChunk = undefined;
    var names: [12][]const u8 = undefined;
    var name_buffers: [12][16]u8 = undefined;
    for (&chunks, &names, &name_buffers, 0..) |*chunk, *name, *buffer, index| {
        name.* = try std.fmt.bufPrint(buffer, "column_{d}", .{index});
        const offset = bytes.items.len;
        try appendPlainI64DataPage(&bytes, a, values);
        chunk.* = .{ .column_id = @constCast(name.*), .file_offset = offset, .compressed_len = bytes.items.len - offset, .uncompressed_len = bytes.items.len - offset, .physical_type = @constCast("int64"), .encoding = @constCast("plain") };
    }
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = row_count, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = row_count, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const inputs = [_]ColumnChunkInput{.{ .column_id = names[0], .bytes = bytes.items[0..chunks[0].compressed_len] }};
    const share = 32 * 1024 * 1024 / chunks.len;
    // Complete batches still account for their physical row-reference arrays.
    try std.testing.expectError(error.ParquetRowGroupTooLarge, buildSupportedI64RowGroupBatchAllocWithLimits(a, inventory, "data", 0, &inputs, .{ .max_struct_allocation_bytes = share }));
    // Decoded payload and structural allocations have independent 32 MiB limits.
    var budget: @import("../../sql/memory_budget.zig") = .{ .backing = a, .limit = share * 2 };
    var decoded = try buildSupportedColumnsAllocWithLimits(budget.allocator(), inventory, "data", 0, &inputs, .{ .max_struct_allocation_bytes = share });
    defer decoded.deinit(budget.allocator());
    try std.testing.expect(budget.peak <= share * 2);
    std.debug.print("Column page: rows={d} peak_bytes={d} per_column_budget={d}\n", .{ row_count, budget.peak, share * 2 });
    try std.testing.expectEqual(@as(usize, row_count), decoded.row_count);
    try std.testing.expectEqual(@as(i64, row_count - 1), try decoded.columns[0].integerAt(row_count - 1));
    try std.testing.expectError(error.ParquetRowGroupTooLarge, buildSupportedColumnsAllocWithLimits(a, inventory, "data", 0, &inputs, .{ .max_struct_allocation_bytes = 1024 }));
    const shared = @import("lake_serving_cache.zig");
    var cache = shared.Cache.init(a);
    defer cache.deinit();
    var reader: shared.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(client), .scope = @splat(0), .context = .{ .io = std.testing.io } };
    defer reader.drain(true);
    for ([_]bool{ false, true }) |cached| {
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &names, .{ .max_input_bytes = 32 * 1024 * 1024, .max_decoded_bytes = 32 * 1024 * 1024, .max_struct_allocation_bytes = 32 * 1024 * 1024 });
        defer cursor.deinit();
        if (cached) cursor.shared_reader = &reader;
        var position: usize = 0;
        while (try cursor.next()) |batch| {
            try batch.validate();
            try std.testing.expect(batch.rowCount() <= 4096);
            try std.testing.expect(batch.external_span != null);
            try std.testing.expectEqual(@as(usize, 0), batch.row_refs.len);
            for (0..batch.rowCount()) |index| {
                const ref = batch.rowRef(index);
                try std.testing.expectEqual(@as(u64, position + index), ref.external.row_ordinal);
                for (batch.columns) |column| try std.testing.expectEqual(@as(i64, @intCast(position + index)), try column.integerAt(index));
            }
            position += batch.rowCount();
        }
        try std.testing.expectEqual(@as(usize, row_count), position);
        try std.testing.expectEqual(@as(usize, chunks.len), cursor.pages_decoded);
        try std.testing.expect(cursor.admission.peak <= 64 * 1024 * 1024);
        if (cached) for (cursor.columns) |column| {
            const held = column.cached.?;
            try std.testing.expect(held.item.owned_columns != null);
            try std.testing.expect(held.item.budget.live < row_count * 16);
        };
    }
}

test "lake persistent cache keeps restart reads and retries writer admission after executor pressure" {
    if (comptime @import("builtin").os.tag == .freestanding or @import("builtin").os.tag == .wasi or @import("builtin").os.tag == .windows) return error.SkipZigTest;
    const Gate = struct {
        var base: std.Io = undefined;
        var denied: bool = true;
        fn concurrent(userdata: ?*anyopaque, result_len: usize, result_alignment: std.mem.Alignment, context: []const u8, context_alignment: std.mem.Alignment, start: *const fn (*const anyopaque, *anyopaque) void) std.Io.ConcurrentError!*std.Io.AnyFuture {
            if (denied) return error.ConcurrencyUnavailable;
            return base.vtable.concurrent(userdata, result_len, result_alignment, context, context_alignment, start);
        }
    };
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/writer-pressure", .{tmp.sub_path});
    defer a.free(root);
    {
        var cache = try PersistentObjectRangeCache.init(io, root);
        defer cache.deinit();
        try std.testing.expectEqual(.enqueued, cache.enqueueWrite("existing", "data"));
        cache.flush();
    }
    Gate.base = io;
    Gate.denied = true;
    var vtable = io.vtable.*;
    vtable.concurrent = Gate.concurrent;
    var cache = try PersistentObjectRangeCache.init(.{ .userdata = io.userdata, .vtable = &vtable }, root);
    defer cache.deinit();
    try std.testing.expect(cache.state.worker == null);
    const bytes = (try cache.readAlloc(a, "existing", 4)).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("data", bytes);
    try std.testing.expectEqual(.dropped, cache.enqueueWrite("new", "next"));
    cache.flush();
    try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().queued_entries);
    Gate.denied = false;
    try std.testing.expectEqual(.enqueued, cache.enqueueWrite("new", "next"));
    cache.flush();
    try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().writes_completed);
    const next = (try cache.readAlloc(a, "new", 4)).?;
    defer a.free(next);
    try std.testing.expectEqualStrings("next", next);
}

test "external lake OffsetIndex reads large pages once and validates lengths and ordinals" {
    const a = std.testing.allocator;
    const storage = @import("../../storage/object_storage.zig");
    for ([_]bool{ false, true }) |dictionary| for (0..4) |fault| {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(a);
        if (dictionary) try appendPlainI64DictionaryPage(&bytes, a, &.{ 10, 20 });
        var starts: [2]usize = undefined;
        var lengths: [2]usize = undefined;
        for (&starts, &lengths) |*start, *len| {
            start.* = bytes.items.len;
            if (dictionary) try appendDictionaryI64DataPage(&bytes, a, 128, 1, &.{ 0x80, 0x02, 1 }) else try appendPlainI64DataPage(&bytes, a, &@as([128]i64, @splat(20)));
            len.* = bytes.items.len - start.*;
        }
        const data_end = bytes.items.len;
        var field: i16 = 0;
        try appendField(&bytes, a, &field, 1, .list);
        try appendListHeader(&bytes, a, .struct_, 2);
        for (starts, lengths, 0..) |start, len, index| {
            var id: i16 = 0;
            try appendField(&bytes, a, &id, 1, .i64);
            try appendI64(&bytes, a, @intCast(start));
            try appendField(&bytes, a, &id, 2, .i32);
            try appendI32(&bytes, a, @intCast(len - @intFromBool(fault == 1 and index == 0)));
            try appendField(&bytes, a, &id, 3, .i64);
            try appendI64(&bytes, a, @intCast(index * 128 + @intFromBool(fault == 2 and index == 1)));
            try appendStop(&bytes, a);
        }
        if (fault == 3) {
            // A valid optional extension makes the index larger than the
            // admitted data-page read. Fall back without fetching this index.
            try appendField(&bytes, a, &field, 4, .binary);
            try appendBinary(&bytes, a, &@as([4096]u8, @splat(0)));
        }
        try appendStop(&bytes, a);
        var memory = storage.MemoryObjectStorage.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("bucket");
        var put = try client.putObject("bucket", "data", bytes.items, .{});
        defer put.deinit(a);
        const Provider = struct {
            base: storage.ObjectStorage,
            vtable: storage.ObjectStorage.VTable,
            calls: usize = 0,
            bytes: usize = 0,
            fn get(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.calls += 1;
                var base = self.base;
                base.allocator = alloc;
                const result = try base.getObject(bucket, key, options);
                self.bytes += result.body.len;
                return result;
            }
        };
        var provider: Provider = .{ .base = client, .vtable = client.vtable.* };
        provider.vtable.get_object = Provider.get;
        var reader = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(.{ .allocator = a, .ptr = &provider, .vtable = &provider.vtable });
        var chunks = [_]external_source.ColumnChunk{.{ .column_id = @constCast("n"), .file_offset = 0, .compressed_len = data_end, .uncompressed_len = data_end, .physical_type = @constCast("int64"), .encoding = @constCast(if (dictionary) "rle_dictionary" else "plain"), .offset_index_offset = data_end, .offset_index_length = @intCast(bytes.items.len - data_end) }};
        var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 256, .file_offset = 0, .total_byte_len = data_end, .column_chunks = &chunks }};
        var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 256, .row_groups = &groups }};
        const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.parquetReader(), inventory, "data", 0, &.{"n"}, .{ .max_input_bytes = 2048 });
        defer cursor.deinit();
        if (fault == 1 or fault == 2) {
            try std.testing.expectError(error.InvalidParquetMetadata, cursor.next());
            continue;
        }
        var rows: usize = 0;
        while (try cursor.next()) |batch| {
            for (0..batch.rowCount()) |index| try std.testing.expectEqual(@as(i64, 20), try batch.columns[0].integerAt(index));
            rows += batch.rowCount();
        }
        try std.testing.expectEqual(@as(usize, 256), rows);
        try std.testing.expectEqual(if (fault == 3) @as(usize, if (dictionary) 3 else 4) else @as(usize, 3) + @intFromBool(dictionary), provider.calls);
        try std.testing.expectEqual(@as(usize, 2), cursor.pages_decoded);
        if (fault != 0) continue;
        // Evict all encoded residency while retaining immutable decoded pages.
        // Warm scans must not refetch payloads, including async lookahead.
        const shared = @import("lake_serving_cache.zig");
        var cache = shared.Cache.initWithMemoryLimit(a, 0);
        defer cache.deinit();
        var shared_reader: shared.Reader = .{ .cache = &cache, .base = reader, .scope = @splat(0), .context = .{} };
        for (0..3) |pass| {
            if (pass == 2) shared_reader.context.io = std.testing.io;
            const before = provider.bytes;
            var warm = try @import("lake_parquet_cursor.zig").Cursor.init(a, shared_reader.reader(), inventory, "data", 0, &.{"n"}, .{ .max_input_bytes = 2048 });
            defer warm.deinit();
            warm.shared_reader = &shared_reader;
            var warm_rows: usize = 0;
            while (try warm.next()) |batch| {
                warm_rows += batch.rowCount();
                for (0..batch.rowCount()) |index| try std.testing.expectEqual(@as(i64, 20), try batch.columns[0].integerAt(index));
            }
            shared_reader.drain(false);
            try std.testing.expectEqual(@as(usize, 256), warm_rows);
            if (pass != 0) {
                try std.testing.expectEqual(@as(usize, 0), warm.pages_decoded);
                // A dictionary prelude can still require its bounded probe.
                try std.testing.expect(provider.bytes - before <= (if (dictionary) @as(usize, 512) else 0));
            }
        }
        shared_reader.context.io = null;
        var strict = try @import("lake_parquet_cursor.zig").Cursor.init(a, shared_reader.reader(), inventory, "data", 0, &.{"n"}, .{ .max_decoded_bytes = 8 });
        defer strict.deinit();
        strict.shared_reader = &shared_reader;
        try std.testing.expectError(error.ParquetPageTooLarge, strict.next());
    };
}

test "external lake page prefetch bounds mixed header discovery to four columns" {
    const a = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    const names = [_][]const u8{ "a", "b", "c", "d", "e" };
    var chunks: [5]external_source.ColumnChunk = undefined;
    var next_offsets: [5]u64 = undefined;
    for (&chunks, &next_offsets, names) |*chunk, *next, name| {
        const start = bytes.items.len;
        try appendPlainI64DataPage(&bytes, a, &.{1});
        next.* = bytes.items.len;
        try appendPlainI64DataPage(&bytes, a, &@as([32]i64, @splat(2)));
        chunk.* = .{ .column_id = @constCast(name), .file_offset = start, .compressed_len = bytes.items.len - start, .uncompressed_len = bytes.items.len - start, .physical_type = @constCast("int64"), .encoding = @constCast("plain") };
    }
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    const Provider = struct {
        base: storage.ObjectStorage,
        vtable: storage.ObjectStorage.VTable,
        offsets: [5]u64,
        ready: std.Io.Event = .unset,
        fn get(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (options.range) |range| for (self.offsets) |offset| {
                if (range.offset == offset) try self.ready.wait(std.testing.io);
            };
            var base = self.base;
            base.allocator = alloc;
            return base.getObject(bucket, key, options);
        }
    };
    var provider: Provider = .{ .base = client, .vtable = client.vtable.*, .offsets = next_offsets };
    provider.vtable.get_object = Provider.get;
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 33, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 33, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const shared = @import("lake_serving_cache.zig");
    var cache = shared.Cache.init(a);
    defer cache.deinit();
    var reader: shared.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(.{ .allocator = a, .ptr = &provider, .vtable = &provider.vtable }), .scope = @splat(0), .context = .{ .io = std.testing.io } };
    var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &names, .{});
    defer {
        provider.ready.set(std.testing.io);
        reader.drain(true);
        cursor.deinit();
    }
    cursor.shared_reader = &reader;
    try std.testing.expectEqual(@as(usize, 1), (try cursor.next()).?.rowCount());
    var pending: usize = 0;
    for (reader.pending) |job| if (job != null) {
        pending += 1;
    };
    try std.testing.expectEqual(@as(usize, 4), pending);
    provider.ready.set(std.testing.io);
    reader.drain(false);
    const batch = (try cursor.next()).?;
    try std.testing.expectEqual(@as(usize, 32), batch.rowCount());
    for (batch.columns) |column| for (0..batch.rowCount()) |row| try std.testing.expectEqual(@as(i64, 2), try column.integerAt(row));
    try std.testing.expect((try cursor.next()) == null);
}

test "external lake optional OffsetIndex local admission falls back to bounded sequential pages" {
    const a = std.testing.allocator;
    const storage = @import("../../storage/object_storage.zig");
    for ([_]bool{false}) |dictionary| for (0..1) |fault| {
        var bytes: std.ArrayList(u8) = .empty;
        defer bytes.deinit(a);
        if (dictionary) try appendPlainI64DictionaryPage(&bytes, a, &.{ 10, 20 });
        var starts: [256]usize = undefined;
        var lengths: [256]usize = undefined;
        for (&starts, &lengths) |*start, *len| {
            start.* = bytes.items.len;
            if (dictionary) try appendDictionaryI64DataPage(&bytes, a, 1, 1, &.{ 0x80, 0x02, 1 }) else try appendPlainI64DataPage(&bytes, a, &@as([1]i64, @splat(20)));
            len.* = bytes.items.len - start.*;
        }
        const data_end = bytes.items.len;
        var field: i16 = 0;
        try appendField(&bytes, a, &field, 1, .list);
        try appendListHeader(&bytes, a, .struct_, 256);
        for (starts, lengths, 0..) |start, len, index| {
            var id: i16 = 0;
            try appendField(&bytes, a, &id, 1, .i64);
            try appendI64(&bytes, a, @intCast(start));
            try appendField(&bytes, a, &id, 2, .i32);
            try appendI32(&bytes, a, @intCast(len - @intFromBool(fault == 1 and index == 0)));
            try appendField(&bytes, a, &id, 3, .i64);
            try appendI64(&bytes, a, @intCast(index * 1 + @intFromBool(fault == 2 and index == 1)));
            try appendStop(&bytes, a);
        }
        if (fault == 3) {
            // A valid optional extension makes the index larger than the
            // admitted data-page read. Fall back without fetching this index.
            try appendField(&bytes, a, &field, 4, .binary);
            try appendBinary(&bytes, a, &@as([4096]u8, @splat(0)));
        }
        try appendStop(&bytes, a);
        var memory = storage.MemoryObjectStorage.init(a);
        defer memory.deinit();
        var client = memory.client();
        try client.makeBucket("bucket");
        var put = try client.putObject("bucket", "data", bytes.items, .{});
        defer put.deinit(a);
        const Provider = struct {
            base: storage.ObjectStorage,
            vtable: storage.ObjectStorage.VTable,
            calls: usize = 0,
            bytes: usize = 0,
            fn get(raw: *anyopaque, alloc: Allocator, bucket: []const u8, key: []const u8, options: storage.GetOptions) !storage.GetResult {
                const self: *@This() = @ptrCast(@alignCast(raw));
                self.calls += 1;
                var base = self.base;
                base.allocator = alloc;
                const result = try base.getObject(bucket, key, options);
                self.bytes += result.body.len;
                return result;
            }
        };
        var provider: Provider = .{ .base = client, .vtable = client.vtable.* };
        provider.vtable.get_object = Provider.get;
        var reader = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(.{ .allocator = a, .ptr = &provider, .vtable = &provider.vtable });
        var chunks = [_]external_source.ColumnChunk{.{ .column_id = @constCast("n"), .file_offset = 0, .compressed_len = data_end, .uncompressed_len = data_end, .physical_type = @constCast("int64"), .encoding = @constCast(if (dictionary) "rle_dictionary" else "plain"), .offset_index_offset = data_end, .offset_index_length = @intCast(bytes.items.len - data_end) }};
        var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 256, .file_offset = 0, .total_byte_len = data_end, .column_chunks = &chunks }};
        var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 256, .row_groups = &groups }};
        const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.parquetReader(), inventory, "data", 0, &.{"n"}, .{ .max_input_bytes = 64 * 1024 });
        defer cursor.deinit();
        if (fault == 1 or fault == 2) {
            try std.testing.expectError(error.InvalidParquetMetadata, cursor.next());
            continue;
        }
        var rows: usize = 0;
        while (try cursor.next()) |batch| {
            for (0..batch.rowCount()) |index| try std.testing.expectEqual(@as(i64, 20), try batch.columns[0].integerAt(index));
            rows += batch.rowCount();
        }
        try std.testing.expectEqual(@as(usize, 256), rows);
        try std.testing.expectEqual(@as(usize, 257), provider.calls);
        try std.testing.expectEqual(@as(usize, 256), cursor.pages_decoded);
        if (fault != 0) continue;
        // Evict all encoded residency while retaining immutable decoded pages.
        // Warm scans must not refetch payloads, including async lookahead.
        const shared = @import("lake_serving_cache.zig");
        var cache = shared.Cache.initWithMemoryLimit(a, 0);
        defer cache.deinit();
        cache.decoded.max_loading_bytes = 8192;
        var shared_reader: shared.Reader = .{ .cache = &cache, .base = reader, .scope = @splat(0), .context = .{} };
        for (0..1) |pass| {
            if (pass == 2) shared_reader.context.io = std.testing.io;
            const before = provider.bytes;
            var warm = try @import("lake_parquet_cursor.zig").Cursor.init(a, shared_reader.reader(), inventory, "data", 0, &.{"n"}, .{ .max_input_bytes = 64 * 1024 });
            defer warm.deinit();
            warm.shared_reader = &shared_reader;
            var warm_rows: usize = 0;
            while (try warm.next()) |batch| {
                warm_rows += batch.rowCount();
                for (0..batch.rowCount()) |index| try std.testing.expectEqual(@as(i64, 20), try batch.columns[0].integerAt(index));
            }
            shared_reader.drain(false);
            try std.testing.expectEqual(@as(usize, 256), warm_rows);
            if (pass != 0) {
                try std.testing.expectEqual(@as(usize, 0), warm.pages_decoded);
                // A dictionary prelude can still require its bounded probe.
                try std.testing.expect(provider.bytes - before <= (if (dictionary) @as(usize, 512) else 0));
            }
        }
    };
}

test "external lake Parquet live admission fits unequal pages and fences cached retained leases" {
    const a = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    const body = try a.alloc(u8, 256 * 1024);
    defer a.free(body);
    @memset(body, 'x');
    var chunks: [66]external_source.ColumnChunk = undefined;
    var names: [66][]const u8 = undefined;
    var buffers: [66][16]u8 = undefined;
    for (&chunks, &names, &buffers, 0..) |*chunk, *name, *buffer, i| {
        name.* = try std.fmt.bufPrint(buffer, "column_{d}", .{i});
        const offset = bytes.items.len;
        for (0..2) |_| {
            if (i == 0) try appendPlainByteArrayDataPage(&bytes, a, &.{body}) else try appendPlainI64DataPage(&bytes, a, &.{@intCast(i)});
        }
        chunk.* = .{ .column_id = @constCast(name.*), .file_offset = offset, .compressed_len = bytes.items.len - offset, .uncompressed_len = bytes.items.len - offset, .physical_type = @constCast(if (i == 0) "byte_array" else "int64"), .encoding = @constCast("plain") };
    }
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 2, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = 2, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const serving = @import("lake_serving_cache.zig");
    var cache = serving.Cache.init(a);
    defer cache.deinit();
    var reader: serving.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(client), .scope = @splat(0), .context = .{ .io = std.testing.io } };
    defer reader.drain(true);
    // Equal shares allowed only 31 KiB for the large string. The complete
    // 66-column cohort fits the unchanged 2 MiB budgets, cold and warm.
    for (0..3) |pass| {
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &names, .{ .max_input_bytes = 2 * 1024 * 1024, .max_decoded_bytes = 2 * 1024 * 1024, .max_struct_allocation_bytes = 2 * 1024 * 1024 });
        defer cursor.deinit();
        if (pass != 0) cursor.shared_reader = &reader;
        for (0..2) |_| {
            const batch = (try cursor.next()).?;
            try std.testing.expectEqualStrings(body, batch.columns[0].values.bytes[0]);
            for (batch.columns[1..], 1..) |column, i| try std.testing.expectEqual(@as(i64, @intCast(i)), try column.integerAt(0));
        }
        try std.testing.expect(try cursor.next() == null);
        try std.testing.expect(cursor.admission.peak <= 4 * 1024 * 1024);
    }
    // A page fits individually but the sum of two retained cohorts does not.
    // Releasing the old result refunds its credit even on failed advancement.
    for ([_]bool{ false, true }) |cached| {
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &names, .{ .max_input_bytes = 512 * 1024, .max_decoded_bytes = 384 * 1024, .max_struct_allocation_bytes = 2 * 1024 * 1024 });
        defer cursor.deinit();
        if (cached) cursor.shared_reader = &reader;
        _ = (try cursor.next()).?;
        const held = (try cursor.retainColumns(a)).?;
        try std.testing.expectError(error.ParquetPageTooLarge, cursor.next());
        held.release();
        // Failed page advancement is terminal for this cursor; a healthy new
        // request must still reuse the global cache under its own policy.
    }
    // Raw scalar payload fits, but aggregate vector/arena capacity does not.
    // Exercise local, cold cached-loader and warm cached-result admission.
    var cold: serving.Reader = .{ .cache = &cache, .base = reader.base, .scope = @splat(9), .context = .{ .io = std.testing.io } };
    defer cold.drain(true);
    for (0..3) |pass| {
        var bounded = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, names[1..], .{ .max_input_bytes = 512 * 1024, .max_decoded_bytes = 2048, .max_struct_allocation_bytes = 4096 });
        defer bounded.deinit();
        if (pass != 0) bounded.shared_reader = if (pass == 1) &cold else &reader;
        try std.testing.expectError(error.ParquetPageTooLarge, bounded.next());
        try std.testing.expect(bounded.admission.peak <= 6144);
    }
    // Result leases remain valid after cursor teardown and own final refunds,
    // with both request-owned buffers and globally cached immutable buffers.
    for ([_]bool{ false, true }) |cached| {
        var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &names, .{});
        var open = true;
        defer if (open) cursor.deinit();
        if (cached) cursor.shared_reader = &reader;
        const batch = (try cursor.next()).?;
        const vector = batch.columns[0];
        const held = (try cursor.retainColumns(a)).?;
        defer held.release();
        cursor.deinit();
        open = false;
        try std.testing.expectEqualStrings(body, vector.values.bytes[0]);
    }
}

test "external lake Parquet live admission refunds faults dictionary credits and cancelled input waits" {
    const Admission = @import("lake_parquet_admission.zig");
    const Run = struct {
        fn run(a: Allocator) !void {
            const state = try Admission.create(a, 4096, 4096, 512);
            defer state.release();
            const dictionary = try state.claim(1024, null);
            defer dictionary.release();
            const data = try state.claim(2048, dictionary);
            defer data.release();
            const allocation = try state.allocator().alloc(u8, 2048);
            defer state.allocator().free(allocation);
            try data.cached(1024);
            {
                const context: @import("lake_read_context.zig").Context = .{};
                try state.reserveInput(5, context);
                var wrapped = false;
                defer if (!wrapped) state.releaseInput(5, context);
                const input = try a.dupe(u8, "input");
                errdefer if (!wrapped) a.free(input);
                const lease = try state.wrapInput(.{ .bytes = input, .owner = .{ .allocation = a } }, 5, context);
                wrapped = true;
                defer lease.release();
                try std.testing.expectEqualStrings("input", lease.bytes);
            }
            try std.testing.expectError(error.ParquetPageTooLarge, state.claim(2048, null));
            try state.reserveInput(512, .{ .io = std.testing.io });
            defer state.releaseInput(512, .{ .io = std.testing.io });
            const Cancel = struct {
                fn check(_: *anyopaque) !void {
                    return error.Canceled;
                }
            };
            var marker: u8 = 0;
            try std.testing.expectError(error.Canceled, state.reserveInput(1, .{ .io = std.testing.io, .checkpoint = .{ .ptr = &marker, .check = Cancel.check } }));
            try std.testing.expectEqual(@as(usize, 512), state.input);
        }
    };
    try Run.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.run, .{});
}

test "external lake Parquet live admission wakes parallel input waiters without raising quota" {
    const Admission = @import("lake_parquet_admission.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const state = try Admission.create(a, 4096, 4096, 512);
    defer state.release();
    try state.reserveInput(512, .{ .io = io });
    const Waiting = struct {
        started: std.Io.Event = .unset,
        io: std.Io,
        fn checkpoint(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.started.set(self.io);
        }
        fn run(self: *@This(), owner: *Admission) !void {
            const context: @import("lake_read_context.zig").Context = .{ .io = self.io, .checkpoint = .{ .ptr = self, .check = checkpoint } };
            try owner.reserveInput(512, context);
            defer owner.releaseInput(512, context);
            try std.testing.expectEqual(@as(usize, 512), owner.input);
        }
    };
    var waiting: Waiting = .{ .io = io };
    var future = try io.concurrent(Waiting.run, .{ &waiting, state });
    defer _ = future.cancel(io) catch {};
    try waiting.started.wait(io);
    state.releaseInput(512, .{ .io = io });
    try future.await(io);
    try std.testing.expectEqual(@as(usize, 0), state.input);
}

test "external lake Parquet live admission cold flight retries under each reader quota" {
    const Admission = @import("lake_parquet_admission.zig");
    const Decoded = @import("lake_decoded_cache.zig");
    const a = std.testing.allocator;
    const io = std.testing.io;
    const tight = try Admission.create(a, 8192, 8192, 8192);
    defer tight.release();
    const held = try tight.claim(4096, null);
    defer held.release();
    try held.cached(15 * 1024);
    const page = try tight.claim(512, null);
    defer page.release();
    const broad = try Admission.create(a, 65536, 65536, 8192);
    defer broad.release();
    var cache: Decoded.Cache = .{ .a = a };
    defer cache.deinit();
    var started: std.Io.Event = .unset;
    var finish: std.Io.Event = .unset;
    const Loader = struct {
        cache: *Decoded.Cache,
        admission: *Admission,
        started: *std.Io.Event,
        finish: *std.Io.Event,
        calls: std.atomic.Value(usize) = .init(0),
        fn load(raw: *anyopaque, item: *Decoded.Item) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            _ = self.calls.fetchAdd(1, .monotonic);
            var loading: Admission.Loading = undefined;
            try loading.begin(self.admission, item);
            defer loading.end();
            self.started.set(std.testing.io);
            try self.finish.wait(std.testing.io);
            _ = item.arena.allocator().alloc(u8, 4096) catch |err| {
                if (loading.failed) return error.ParquetPageTooLarge;
                return err;
            };
        }
        fn run(self: *@This()) !Decoded.Lease {
            return self.cache.acquire(@splat(19), 8192, .{ .io = std.testing.io }, .{ .ptr = self, .load = load });
        }
    };
    var first: Loader = .{ .cache = &cache, .admission = tight, .started = &started, .finish = &finish };
    var second: Loader = .{ .cache = &cache, .admission = broad, .started = &started, .finish = &finish };
    var leader = try io.concurrent(Loader.run, .{&first});
    defer _ = leader.cancel(io) catch {};
    try started.wait(io);
    var follower = try io.concurrent(Loader.run, .{&second});
    var follower_joined = false;
    defer if (!follower_joined) {
        if (follower.cancel(io)) |lease| lease.release() else |_| {}
    };
    var joined = false;
    for (0..1000) |_| {
        while (!cache.mutex.tryLock()) std.atomic.spinLoopHint();
        joined = if (cache.flights.get(@splat(19))) |flight| flight.refs > 1 else false;
        cache.mutex.unlock();
        if (joined) break;
        try io.sleep(.fromMilliseconds(1), .awake);
    }
    // Unblock both tasks even if the synchronization assertion fails.
    finish.set(io);
    try std.testing.expect(joined);
    try std.testing.expectError(error.ParquetPageTooLarge, leader.await(io));
    const outcome = follower.await(io);
    follower_joined = true;
    const result = try outcome;
    defer result.release();
    try std.testing.expectEqual(@as(usize, 1), second.calls.load(.monotonic));
    try std.testing.expectEqual(@as(usize, 15 * 1024), tight.resident);
    try std.testing.expectEqual(@as(usize, 0), broad.resident);
}

test "external lake Parquet page phases leave CPU admission free during delayed fetch and cancel cleanly" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Scheduler = @import("../../sql/parallel_scheduler.zig");
    const serving = @import("lake_serving_cache.zig");
    const Cursor = @import("lake_parquet_cursor.zig").Cursor;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try appendPlainI64DataPage(&bytes, a, &.{11});
    const split = bytes.items.len;
    try appendPlainI64DataPage(&bytes, a, &.{22});
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("a"), .file_offset = 0, .compressed_len = split, .uncompressed_len = split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
        .{ .column_id = @constCast("b"), .file_offset = split, .compressed_len = bytes.items.len - split, .uncompressed_len = bytes.items.len - split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
    };
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 1, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = @constCast("version"), .byte_len = bytes.items.len, .row_count = 1, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const Reader = struct {
        bytes: []const u8,
        entered: std.Io.Event = .unset,
        gate: std.Io.Event = .unset,
        calls: std.atomic.Value(usize) = .init(0),
        fn read(raw: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.calls.fetchAdd(1, .acq_rel) + 1 == 2) self.entered.set(std.testing.io);
            try self.gate.wait(std.testing.io);
            return allocator.dupe(u8, self.bytes[@intCast(offset)..][0..len]);
        }
        fn run(cursor: *Cursor) !?@import("../../storage/rowsource/types.zig").ColumnBatch {
            return cursor.next();
        }
        fn cpu() usize {
            return 7;
        }
    };
    var delayed: Reader = .{ .bytes = bytes.items };
    var scheduler: Scheduler.Scheduler = .{ .max_workers = 1, .max_io_workers = 2 };
    var cache = serving.Cache.init(a);
    defer cache.deinit();
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var shared: serving.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(memory.client()), .scope = @splat(0), .context = .{ .io = io } };
    defer shared.drain(true);
    for ([_]MaterializationLimits{ .{}, .{ .max_input_bytes = 1024 * 1024, .max_decoded_bytes = 1024 * 1024 } }) |limits| {
        for ([_]bool{ false, true }) |cancel| {
            delayed.entered.reset();
            delayed.gate.reset();
            delayed.calls.store(0, .release);
            var cursor = try Cursor.init(a, .{ .ctx = &delayed, .read_range_alloc = Reader.read }, inventory, "data", 0, &.{ "a", "b" }, limits);
            defer cursor.deinit();
            cursor.shared_reader = &shared;
            cursor.scheduler = &scheduler;
            // A separate scope makes both passes physically cold.
            shared.scope = @splat(@intFromBool(cancel));
            var future = try io.concurrent(Reader.run, .{&cursor});
            var joined = false;
            defer if (!joined) {
                _ = future.cancel(io) catch {};
            };
            try delayed.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(10) } });
            while (!scheduler.mutex.tryLock()) std.atomic.spinLoopHint();
            const io_workers = scheduler.io_workers;
            const cpu_workers = scheduler.workers - scheduler.io_workers;
            scheduler.mutex.unlock();
            try std.testing.expectEqual(@as(usize, 2), io_workers);
            try std.testing.expectEqual(@as(usize, 0), cpu_workers);
            var unrelated = scheduler.submit(io, 1, Reader.cpu, .{}) orelse return error.TestUnexpectedResult;
            try std.testing.expectEqual(@as(usize, 7), unrelated.await(io));
            if (cancel) {
                const result = future.cancel(io);
                joined = true;
                try std.testing.expectError(error.Canceled, result);
            } else {
                delayed.gate.set(io);
                const outcome = future.await(io);
                joined = true;
                const batch = (try outcome).?;
                try std.testing.expectEqual(@as(i64, 11), try batch.columns[0].integerAt(0));
                try std.testing.expectEqual(@as(i64, 22), try batch.columns[1].integerAt(0));
            }
            try std.testing.expectEqual(@as(usize, 0), cursor.admission.input);
            try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
            try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
        }
    }
}

test "external lake Parquet read ahead and index discovery overlap physical payload phases at default quotas cancel and preserve saturated inline work" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Scheduler = @import("../../sql/parallel_scheduler.zig");
    const serving = @import("lake_serving_cache.zig");
    const Cursor = @import("lake_parquet_cursor.zig").Cursor;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try appendPlainI64DataPage(&bytes, a, &.{-1});
    const first_small = bytes.items.len;
    try appendPlainI64DataPage(&bytes, a, &@as([128]i64, @splat(11)));
    const split = bytes.items.len;
    try appendPlainI64DataPage(&bytes, a, &.{-1});
    const second_small = bytes.items.len - split;
    try appendPlainI64DataPage(&bytes, a, &@as([128]i64, @splat(22)));
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("a"), .file_offset = 0, .compressed_len = split, .uncompressed_len = split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
        .{ .column_id = @constCast("b"), .file_offset = split, .compressed_len = bytes.items.len - split, .uncompressed_len = bytes.items.len - split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
    };
    const data_end = bytes.items.len;
    var index_starts: [2]usize = undefined;
    var index_lengths: [2]usize = undefined;
    for (&chunks, &index_starts, &index_lengths, [_]usize{ first_small, second_small }) |*chunk, *start, *len, small| {
        start.* = bytes.items.len;
        var field: i16 = 0;
        try appendField(&bytes, a, &field, 1, .list);
        try appendListHeader(&bytes, a, .struct_, 2);
        for (0..2) |page_index| {
            var id: i16 = 0;
            try appendField(&bytes, a, &id, 1, .i64);
            try appendI64(&bytes, a, @intCast(chunk.file_offset + if (page_index == 0) @as(usize, 0) else small));
            try appendField(&bytes, a, &id, 2, .i32);
            try appendI32(&bytes, a, @intCast(if (page_index == 0) small else chunk.compressed_len - small));
            try appendField(&bytes, a, &id, 3, .i64);
            try appendI64(&bytes, a, @intCast(page_index));
            try appendStop(&bytes, a);
        }
        try appendStop(&bytes, a);
        len.* = bytes.items.len - start.*;
    }
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 129, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = @constCast("version"), .byte_len = bytes.items.len, .row_count = 129, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const Reader = struct {
        bytes: []const u8,
        data_end: usize,
        entered: std.Io.Event = .unset,
        gate: std.Io.Event = .unset,
        indexes: std.atomic.Value(usize) = .init(0),
        index_entered: std.Io.Event = .unset,
        index_gate: std.Io.Event = .unset,
        calls: std.atomic.Value(usize) = .init(0),
        bodies: std.atomic.Value(usize) = .init(0),
        body_entered: std.Io.Event = .unset,
        body_gate: std.Io.Event = .unset,
        fn read(raw: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (offset >= self.data_end) {
                if (self.indexes.fetchAdd(1, .acq_rel) + 1 == 2) self.index_entered.set(std.testing.io);
                try self.index_gate.wait(std.testing.io);
                return allocator.dupe(u8, self.bytes[@intCast(offset)..][0..len]);
            }
            if (len > 512) {
                if (self.bodies.fetchAdd(1, .acq_rel) + 1 == 2) self.body_entered.set(std.testing.io);
                try self.body_gate.wait(std.testing.io);
            } else {
                if (self.calls.fetchAdd(1, .acq_rel) + 1 == 2) self.entered.set(std.testing.io);
                try self.gate.wait(std.testing.io);
            }
            return allocator.dupe(u8, self.bytes[@intCast(offset)..][0..len]);
        }
        fn run(cursor: *Cursor) !?@import("../../storage/rowsource/types.zig").ColumnBatch {
            return cursor.next();
        }
        fn cpu() usize {
            return 7;
        }
    };
    var delayed: Reader = .{ .bytes = bytes.items, .data_end = data_end };
    var scheduler: Scheduler.Scheduler = .{ .max_workers = 1, .max_io_workers = 2 };
    var cache = serving.Cache.init(a);
    defer cache.deinit();
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var shared: serving.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(memory.client()), .scope = @splat(0), .context = .{ .io = io } };
    defer shared.drain(true);
    var case_scope: u8 = 0;
    for ([_]bool{ false, true }) |indexed| {
        for (&chunks, index_starts, index_lengths) |*chunk, start, len| {
            chunk.offset_index_offset = if (indexed) start else null;
            chunk.offset_index_length = if (indexed) @intCast(len) else null;
        }
        for ([_]MaterializationLimits{ .{}, .{ .max_input_bytes = 1024 * 1024, .max_decoded_bytes = 1024 * 1024 } }) |limits| {
            for ([_]bool{ false, true }) |cancel| {
                for ([_]usize{ 0, 2 }) |lanes| {
                    scheduler.max_io_workers = lanes;
                    delayed.indexes.store(0, .release);
                    delayed.index_entered.reset();
                    delayed.index_gate.reset();
                    delayed.entered.reset();
                    delayed.gate.reset();
                    delayed.calls.store(0, .release);
                    delayed.bodies.store(0, .release);
                    delayed.body_entered.reset();
                    delayed.body_gate.reset();
                    if (lanes == 0) {
                        delayed.index_gate.set(io);
                        delayed.gate.set(io);
                        delayed.body_gate.set(io);
                    }
                    var cursor = try Cursor.init(a, .{ .ctx = &delayed, .read_range_alloc = Reader.read }, inventory, "data", 0, &.{ "a", "b" }, limits);
                    defer cursor.deinit();
                    cursor.shared_reader = &shared;
                    cursor.scheduler = &scheduler;
                    // Model a predicate survivor beyond a tiny earlier page.
                    // Admission must use the larger surviving indexed range.
                    cursor.position = 1;
                    // A separate scope makes both passes physically cold.
                    shared.scope = @splat(case_scope);
                    case_scope += 1;
                    var future = try io.concurrent(Reader.run, .{&cursor});
                    var joined = false;
                    defer if (!joined) {
                        _ = future.cancel(io) catch {};
                    };
                    if (lanes != 0) {
                        if (indexed) try delayed.index_entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(10) } });
                        delayed.index_gate.set(io);
                        if (!indexed) try delayed.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(10) } });
                        delayed.gate.set(io);
                        try delayed.body_entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(10) } });
                        while (!scheduler.mutex.tryLock()) std.atomic.spinLoopHint();
                        const io_workers = scheduler.io_workers;
                        const cpu_workers = scheduler.workers - scheduler.io_workers;
                        const io_bytes = scheduler.io_bytes;
                        scheduler.mutex.unlock();
                        try std.testing.expectEqual(@as(usize, 2), io_workers);
                        try std.testing.expectEqual(@as(usize, 0), cpu_workers);
                        try std.testing.expectEqual(data_end - first_small - second_small, io_bytes);
                        var unrelated = scheduler.submit(io, 1, Reader.cpu, .{}) orelse return error.TestUnexpectedResult;
                        try std.testing.expectEqual(@as(usize, 7), unrelated.await(io));
                    }
                    if (cancel and lanes != 0) {
                        const result = future.cancel(io);
                        joined = true;
                        try std.testing.expectError(error.Canceled, result);
                    } else {
                        delayed.body_gate.set(io);
                        const outcome = future.await(io);
                        joined = true;
                        const batch = (try outcome).?;
                        try std.testing.expectEqual(@as(i64, 11), try batch.columns[0].integerAt(0));
                        try std.testing.expectEqual(@as(i64, 22), try batch.columns[1].integerAt(0));
                        try std.testing.expectEqual(@as(usize, if (indexed) 0 else 4), delayed.calls.load(.acquire));
                        try std.testing.expectEqual(@as(usize, 2), delayed.bodies.load(.acquire));
                    }
                    try std.testing.expectEqual(@as(usize, 0), cursor.admission.input);
                    try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
                    try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
                }
            }
        }
    }
}

test "external lake Parquet typed cache payload faults retain dictionary ownership after cursor teardown" {
    const Scenario = struct {
        fn run(a: Allocator) !void {
            var bytes: std.ArrayList(u8) = .empty;
            defer bytes.deinit(a);
            try appendPlainI64DictionaryPage(&bytes, a, &.{ 11, 22 });
            try appendOptionalDictionaryI64DataPageV2(&bytes, a, &.{ 0, null, 1 }, 1, &.{ 3, 0b10 });
            var chunks = [_]external_source.ColumnChunk{.{ .column_id = @constCast("amount"), .file_offset = 0, .compressed_len = bytes.items.len, .uncompressed_len = bytes.items.len, .physical_type = @constCast("int64"), .encoding = @constCast("rle_dictionary"), .nullable = true }};
            var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 3, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
            var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = @constCast("version"), .byte_len = bytes.items.len, .row_count = 3, .row_groups = &groups }};
            const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
            const Reader = struct {
                data: []const u8,
                fn read(raw: *anyopaque, allocator: Allocator, _: []const u8, _: []const u8, offset: u64, len: usize) ![]u8 {
                    const self: *@This() = @ptrCast(@alignCast(raw));
                    return allocator.dupe(u8, self.data[@intCast(offset)..][0..len]);
                }
            };
            var source: Reader = .{ .data = bytes.items };
            const serving = @import("lake_serving_cache.zig");
            var cache = serving.Cache.init(a);
            defer cache.deinit();
            var memory = @import("../../storage/object_storage.zig").MemoryObjectStorage.init(a);
            defer memory.deinit();
            var shared: serving.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(memory.client()), .scope = @splat(0), .context = .{ .io = std.testing.io } };
            defer shared.drain(true);
            var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, .{ .ctx = &source, .read_range_alloc = Reader.read }, inventory, "data", 0, &.{"amount"}, .{});
            var open = true;
            defer if (open) cursor.deinit();
            cursor.shared_reader = &shared;
            const batch = (try cursor.next()).?;
            const values = batch.columns[0];
            const held = (try cursor.retainColumns(a)).?;
            defer held.release();
            cursor.deinit();
            open = false;
            try std.testing.expectEqual(@as(i64, 11), try values.integerAt(0));
            try std.testing.expect(values.nulls.isNull(1));
            try std.testing.expectEqual(@as(i64, 22), try values.integerAt(2));
        }
    };
    try Scenario.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Scenario.run, .{});
}

test "external lake Parquet speculative pull phases preserve CPU headroom and drop saturated work" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const scheduling = @import("../../sql/parallel_scheduler.zig");
    const caching = @import("lake_serving_cache.zig");
    const Cursor = @import("lake_parquet_cursor.zig").Cursor;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try appendPlainI64DataPage(&bytes, a, &.{11});
    const split = bytes.items.len;
    try appendPlainI64DataPage(&bytes, a, &.{22});
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("a"), .file_offset = 0, .compressed_len = split, .uncompressed_len = split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
        .{ .column_id = @constCast("b"), .file_offset = split, .compressed_len = bytes.items.len - split, .uncompressed_len = bytes.items.len - split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
    };
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = 1, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = @constCast("version"), .byte_len = bytes.items.len, .row_count = 1, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const Reader = struct {
        bytes: []const u8,
        width: usize,
        calls: std.atomic.Value(usize) = .init(0),
        entered: std.Io.Event = .unset,
        gate: std.Io.Event = .unset,
        fn read(raw: *anyopaque, alloc: Allocator, _: []const u8, _: []const u8, offset: u64, len: usize) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.calls.fetchAdd(1, .acq_rel) + 1 == self.width) self.entered.set(std.testing.io);
            try self.gate.wait(std.testing.io);
            return alloc.dupe(u8, self.bytes[@intCast(offset)..][0..len]);
        }
        fn cpu(gate: ?*std.Io.Event) anyerror!usize {
            if (gate) |g| try g.wait(std.testing.io);
            return 7;
        }
    };
    const Run = struct {
        reader: *Reader,
        shared: *caching.Reader,
        inventory: external_source.Inventory,
        names: []const []const u8,
        speculative: bool,
        input_limit: usize = 256 * 1024 * 1024,
        fn execute(self: *@This()) !i64 {
            var budget: @import("../../sql/memory_budget.zig") = .{ .backing = std.heap.page_allocator, .limit = 6 * 1024 * 1024 };
            defer std.debug.assert(budget.live == 0);
            var cursor = try Cursor.init(budget.allocator(), .{ .ctx = self.reader, .read_range_alloc = Reader.read }, self.inventory, "data", 0, self.names, .{ .max_input_bytes = self.input_limit });
            defer cursor.deinit();
            cursor.shared_reader = self.shared;
            cursor.scheduler = self.shared.scheduler;
            cursor.speculative = self.speculative;
            try cursor.prepareEvidence();
            const batch = (try cursor.next()).?;
            var result: i64 = 0;
            for (batch.columns) |column| result += try column.integerAt(0);
            return result;
        }
    };
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var nonce: u8 = 0;
    const Mode = enum { success, cancel, cpu_full, io_full, cpu_input_full, input_full };
    for (1..3) |width| for ([_]Mode{ .success, .cancel, .cpu_full, .io_full, .cpu_input_full, .input_full }) |mode| {
        const tight_input = mode == .cpu_input_full or mode == .input_full;
        const busy_cpu = mode == .cpu_full or mode == .cpu_input_full;
        var scheduler: scheduling.Scheduler = .{ .max_workers = 1, .max_io_workers = if (mode == .io_full) 0 else 2 };
        var cache = caching.Cache.init(a);
        defer cache.deinit();
        var shared: caching.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(memory.client()), .scope = @splat(nonce), .context = .{ .io = io, .deadline_ns = @import("antfly_platform").time.monotonicNs() + 5 * std.time.ns_per_s }, .scheduler = &scheduler };
        defer shared.drain(true);
        nonce += 1;
        var reader: Reader = .{ .bytes = bytes.items, .width = if (tight_input) 1 else width };
        var cpu_gate: std.Io.Event = .unset;
        var busy: ?scheduling.Task(anyerror!usize) = if (busy_cpu) scheduler.submit(io, 1, Reader.cpu, .{@as(?*std.Io.Event, &cpu_gate)}) else null;
        defer if (busy) |*task| {
            _ = task.cancel(io) catch {};
        };
        const names = [_][]const u8{ "a", "b" };
        var run: Run = .{ .reader = &reader, .shared = &shared, .inventory = inventory, .names = names[0..width], .speculative = true, .input_limit = if (tight_input) split else 256 * 1024 * 1024 };
        var task = scheduler.submitPullTransient(io, 6 * 1024 * 1024, Run.execute, .{&run}).?;
        defer if (task.future != null) {
            _ = task.cancel(io) catch {};
        };
        if (mode == .io_full) {
            try std.testing.expectError(error.ConcurrencyUnavailable, task.await(io));
            try std.testing.expectEqual(@as(usize, 0), reader.calls.load(.acquire));
        } else {
            try reader.entered.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(10) } });
            while (!scheduler.mutex.tryLock()) std.atomic.spinLoopHint();
            const cpus = scheduler.workers - scheduler.io_workers;
            const ios = scheduler.io_workers;
            const pulls = scheduler.pull_workers;
            scheduler.mutex.unlock();
            try std.testing.expectEqual(@as(usize, @intFromBool(busy_cpu)), cpus);
            if (tight_input) {
                // A nonblocking input decline may already have drained the
                // other phase before this observer resumes from the gate.
                try std.testing.expect(ios <= width and pulls <= 1);
            } else {
                try std.testing.expectEqual(width, ios);
                try std.testing.expectEqual(@as(usize, 1), pulls);
            }
            if (mode == .success) {
                var unrelated = scheduler.submit(io, 1, Reader.cpu, .{@as(?*std.Io.Event, null)}).?;
                try std.testing.expectEqual(@as(usize, 7), try unrelated.await(io));
            }
            if (mode == .cancel) {
                try std.testing.expectError(error.Canceled, task.cancel(io));
            } else {
                reader.gate.set(io);
                if (busy_cpu) {
                    // Complete while the unrelated CPU task is still blocked.
                    // A retained encoded page must never wait on an I/O phase
                    // whose input reservation depends on that same page.
                    try std.testing.expectError(error.ConcurrencyUnavailable, task.await(io));
                    try std.testing.expectEqual(@as(usize, 0), cache.decoded.entries.count());
                } else if (tight_input) {
                    if (task.await(io)) |sum| {
                        try std.testing.expectEqual(@as(i64, if (width == 1) 11 else 33), sum);
                    } else |err| try std.testing.expectEqual(error.ConcurrencyUnavailable, err);
                } else try std.testing.expectEqual(@as(i64, if (width == 1) 11 else 33), try task.await(io));
            }
        }
        try std.testing.expectEqual(@as(usize, 0), scheduler.pull_workers);
        try std.testing.expectEqual(@as(usize, 0), scheduler.pull_bytes);
        try std.testing.expectEqual(@as(usize, 0), scheduler.io_workers);
        if (busy_cpu or mode == .io_full or tight_input) {
            // Optional admission failure never rejects the authoritative pull.
            reader.gate.set(io);
            run.speculative = false;
            try std.testing.expectEqual(@as(i64, if (width == 1) 11 else 33), try run.execute());
        }
        if (busy) |*held| {
            cpu_gate.set(io);
            try std.testing.expectEqual(@as(usize, 7), try held.await(io));
            busy = null;
        }
        try std.testing.expectEqual(@as(usize, 0), scheduler.workers);
        try std.testing.expectEqual(@as(usize, 0), scheduler.bytes);
    };
}

test "external lake opening disk inventory checkpoints accelerate clean restart and fail closed" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/checkpoint-cache", .{tmp.sub_path});
    defer a.free(root);
    const policy: PersistentObjectRangeCachePolicy = .{ .max_total_bytes = 8192, .max_entries = 4 };
    {
        var cache = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer cache.deinit();
        try std.testing.expectEqual(.enqueued, cache.enqueueWrite("key", "data"));
        cache.flush();
    }
    {
        var cache = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer cache.deinit();
        try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().inventory_checkpoint_hits);
        try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().inventory_scan_entries);
        const bytes = (try cache.readAlloc(a, "key", 4)).?;
        defer a.free(bytes);
        try std.testing.expectEqualStrings("data", bytes);
        var dir = try std.Io.Dir.cwd().openDir(io, root, .{});
        defer dir.close(io);
        try std.testing.expectError(error.FileNotFound, dir.openFile(io, "INVENTORY.clean", .{}));
    }
    // New directory entries invalidate the clean image (including interrupted
    // writes); a corrupt or absent checkpoint never disables demand recovery.
    {
        // Older timestamp-only witnesses are not sufficient even when their
        // payload and directory stamp are otherwise valid.
        var dir = try std.Io.Dir.cwd().openDir(io, root, .{});
        defer dir.close(io);
        const previous = try dir.readFileAlloc(io, "INVENTORY.clean", a, .limited(8192));
        defer a.free(previous);
        previous[0..5].* = "AFIC1".*;
        try dir.writeFile(io, .{ .sub_path = "INVENTORY.clean", .data = previous });
    }
    {
        var cache = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer cache.deinit();
        try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().inventory_checkpoint_hits);
        try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().inventory_scan_entries);
    }
    {
        var dir = try std.Io.Dir.cwd().openDir(io, root, .{});
        defer dir.close(io);
        try dir.writeFile(io, .{ .sub_path = "unexpected", .data = "changed" });
    }
    {
        var cache = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
        defer cache.deinit();
        try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().inventory_checkpoint_hits);
        try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().inventory_scan_entries);
    }
    {
        var dir = try std.Io.Dir.cwd().openDir(io, root, .{});
        defer dir.close(io);
        try dir.writeFile(io, .{ .sub_path = "INVENTORY.clean", .data = "corrupt" });
    }
    var cache = try PersistentObjectRangeCache.initWithPolicy(io, root, .plaintext, policy);
    defer cache.deinit();
    try std.testing.expectEqual(@as(usize, 0), cache.statsSnapshot().inventory_checkpoint_hits);
    try std.testing.expectEqual(@as(usize, 1), cache.statsSnapshot().inventory_scan_entries);
    const bytes = (try cache.readAlloc(a, "key", 4)).?;
    defer a.free(bytes);
    try std.testing.expectEqualStrings("data", bytes);
}

test "external lake selected hydration reuses complete small chunks without diagnostic read ahead" {
    const a = std.testing.allocator;
    var bytes: std.ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    var values: [4096]i64 = undefined;
    for (&values, 0..) |*value, i| value.* = @intCast(i);
    try appendPlainI64DataPage(&bytes, a, &values);
    const split = bytes.items.len;
    try appendPlainI64DataPage(&bytes, a, &values);
    const storage = @import("../../storage/object_storage.zig");
    var memory = storage.MemoryObjectStorage.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    var put = try client.putObject("bucket", "data", bytes.items, .{});
    defer put.deinit(a);
    var chunks = [_]external_source.ColumnChunk{
        .{ .column_id = @constCast("a"), .file_offset = 0, .compressed_len = split, .uncompressed_len = split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
        .{ .column_id = @constCast("b"), .file_offset = split, .compressed_len = bytes.items.len - split, .uncompressed_len = bytes.items.len - split, .physical_type = @constCast("int64"), .encoding = @constCast("plain") },
    };
    var groups = [_]external_source.RowGroup{.{ .ordinal = 0, .row_count = values.len, .file_offset = 0, .total_byte_len = bytes.items.len, .column_chunks = &chunks }};
    var files = [_]external_source.FileEntry{.{ .file_id = @constCast("data"), .object_uri = @constCast("s3://bucket/data"), .etag = put.etag.?, .byte_len = bytes.items.len, .row_count = values.len, .row_groups = &groups }};
    const inventory: external_source.Inventory = .{ .format = .parquet, .source_id = @constCast("events"), .source_uri = @constCast("s3://bucket"), .snapshot_id = @constCast("v1"), .schema_fingerprint = @constCast("v1"), .files = &files };
    const shared = @import("lake_serving_cache.zig");
    var cache = shared.Cache.init(a);
    defer cache.deinit();
    var reader: shared.Reader = .{ .cache = &cache, .base = @import("lake_object_reader.zig").ObjectStorageRangeReader.init(client), .scope = @splat(65), .context = .{} };
    var cursor = try @import("lake_parquet_cursor.zig").Cursor.init(a, reader.reader(), inventory, "data", 0, &.{ "a", "b" }, .{});
    defer cursor.deinit();
    cursor.shared_reader = &reader;
    cursor.selected_hydration = true;
    cursor.row_end = 2;
    const batch = (try cursor.next()).?;
    try std.testing.expectEqual(@as(usize, 2), batch.rowCount());
    try std.testing.expectEqual(@as(i64, 1), try batch.columns[0].integerAt(1));
    try std.testing.expectEqual(@as(i64, 1), try batch.columns[1].integerAt(1));
    // No tracing, async prefetch or generic one-MiB window is available. Each
    // whole chunk must still satisfy both header discovery and page payload.
    try std.testing.expectEqual(@as(u64, 2), cache.snapshot().provider_reads);
}

test "external lake range cache requires its owner's storage policy before opening the directory" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const base = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(base);
    const root = try std.fs.path.join(a, &.{ base, "cache" });
    defer a.free(root);
    try std.testing.expectError(error.LakeCacheEncryptionRequired, PersistentObjectRangeCache.initWithPolicy(io, root, .memory_only, .{}));
    try std.testing.expectError(error.LakeCacheEncryptionRequired, PersistentObjectRangeCache.initWithPolicy(io, root, .{ .encrypted = "" }, .{}));
    try std.testing.expectError(error.FileNotFound, tmp.dir.statFile(io, "cache", .{}));
}

test "lake persistent encrypted ranges bind identity and length and never stage plaintext" {
    const a = std.testing.allocator;
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    const io = threaded.io();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "ring", .data =
        \\{"active":"one","keys":[{"id":"one","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "ring", a);
    defer a.free(path);
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const key = "private-source/never-public-12345678";
    const other = "private-source/never-public-87654321";
    const bytes = "not for storage in the clear at any point";
    {
        // The serving owner supplies protection even with empty I/O resources.
        const Serving = @import("lake_serving_cache.zig").Cache;
        var cache = Serving.initWithPersistence(a, null, .{ .encrypted = path });
        defer cache.deinit();
        try cache.ensurePersistent(io, root, .{}, .{});
        try std.testing.expect(cache.persistentReady());
        try std.testing.expectEqualStrings("one", cache.persistent.?.keyDependency().?.key_reference);
    }
    const enrolled = try std.fs.path.join(a, &.{ root, cache_key_mount.directory_name });
    defer a.free(enrolled);
    try std.testing.expectError(error.LakeCacheEncryptionRequired, PersistentObjectRangeCache.initWithPolicy(io, enrolled, .plaintext, .{}));
    var disk = try PersistentObjectRangeCache.initWithPolicyAndResources(io, root, .{ .encrypted = path }, .{}, .{});
    defer disk.deinit();
    const mounted = disk.keyDependency().?;
    try std.testing.expectEqualStrings("one", mounted.key_reference);
    try std.testing.expectEqual(.disposable, mounted.recovery);
    const name = try disk.cachePathAlloc(a, key);
    defer a.free(name);
    const second = try disk.cachePathAlloc(a, other);
    defer a.free(second);
    const plain_name = try objectRangeCacheKeyDigestHexAlloc(a, key);
    defer a.free(plain_name);
    try std.testing.expect(!std.mem.eql(u8, std.fs.path.basename(name), plain_name));
    // Reads and writes on an open owner must not reopen the provider.
    try tmp.dir.deleteFile(io, "ring");
    try std.testing.expectEqual(.enqueued, disk.enqueueWrite(key, bytes));
    try std.testing.expectEqual(.enqueued, disk.enqueueWrite(other, bytes));
    disk.flush();
    const size = encrypted_range_overhead + bytes.len;
    try std.testing.expectEqual(@as(usize, 2 * size), disk.statsSnapshot().stored_bytes);
    const wire = try std.Io.Dir.cwd().readFileAlloc(io, name, a, .limited(size + 1));
    defer a.free(wire);
    try std.testing.expectEqual(size, wire.len);
    try std.testing.expect(std.mem.indexOf(u8, wire, bytes) == null);
    try std.testing.expect(std.mem.indexOf(u8, wire, key) == null);
    try std.testing.expect(try disk.readMapped(a, key, bytes.len, objectRangeCacheDigest(bytes), .{ .io = io }) == null);
    const first = (try disk.readAlloc(a, key, bytes.len)).?;
    defer a.free(first);
    try std.testing.expectEqualStrings(bytes, first);
    // Even identical payloads cannot be moved to another credential scope.
    try persistentObjectRangeWriteFileAtomically(io, second, wire, .cache_only);
    try std.testing.expect(try disk.readAlloc(a, other, bytes.len) == null);
    wire[wire.len - 1] ^= 1;
    try persistentObjectRangeWriteFileAtomically(io, name, wire, .cache_only);
    try std.testing.expect(try disk.readAlloc(a, key, bytes.len) == null);
    try std.testing.expectEqual(@as(usize, 2), disk.statsSnapshot().corrupt_entries_removed);
    try std.testing.expectEqual(.enqueued, disk.enqueueWrite(key, bytes));
    disk.flush();
    const replacement = try std.Io.Dir.cwd().readFileAlloc(io, name, a, .limited(size + 1));
    defer a.free(replacement);
    try std.testing.expect(!std.mem.eql(u8, wire[0..encrypted_range_overhead], replacement[0..encrypted_range_overhead]));
    try persistentObjectRangeWriteFileAtomically(io, name, replacement[0 .. replacement.len - 1], .cache_only);
    try std.testing.expect(try disk.readAlloc(a, key, bytes.len) == null);
}
