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

//! Persistent full-text index catalog with WAL for crash safety.
//!
//! Wraps IndexWriter (in-memory) with durable metadata. Full-text segment bytes
//! are immutable AFSM segment files when a host file store is available; the
//! metadata backend tracks active segment ids, ranges, deletions, and committed
//! WAL state. The WAL ensures that in-flight batches survive crashes. On
//! recovery, the WAL is replayed to reconstruct any batches that were written
//! but not yet published.
//!
//! Architecture:
//!   PersistentIndex
//!   ├── IndexWriter (existing, in-memory snapshot management)
//!   ├── Segment files (<path>/segments/*.seg) — immutable full-text segments
//!   ├── Main backend (<path>/index/) — metadata/catalog only
//!   └── WAL backend (<path>/wal/) — pending batches for crash recovery
//!
//! Write flow:
//!   1. WAL.append(serialized_batch) → returns LSN (durable)
//!   2. Publish immutable segment file atomically
//!   3. Metadata txn: update active segments/ranges + committed_lsn = LSN
//!   4. IndexWriter.addSegmentWithId(segment) → new in-memory snapshot
//!   4. WAL.truncate(LSN)

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const platform_sync = @import("antfly_platform").sync;
const projection_seal = @import("projection_seal.zig");
const builtin = @import("builtin");
const build_options = @import("build_options");
const wal_trace = @import("write_amplification_trace.zig");
const Allocator = std.mem.Allocator;
const backend_adapter = @import("backend_adapter.zig");
const backend_erased = @import("backend_erased.zig");
const backend_types = @import("backend_types.zig");
const native_artifact_sink = @import("native_artifact_sink.zig");
const mem_backend = @import("mem_backend.zig");
const native_catalog_backend = @import("native_catalog_backend.zig");
const lsm_backend = @import("lsm_backend/mod.zig");
const storage_io = lsm_backend.storage_io;
const protected_text = @import("protected_text_segment.zig");
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const CancellationToken = @import("antfly_cancellation").CancellationToken;
const platform_time = @import("antfly_platform").time;
const wal_mod = if (builtin.os.tag == .freestanding) @import("portable_wal.zig") else @import("wal.zig");
const CommitBackend = wal_mod.CommitBackend;
const CommitStats = wal_mod.CommitStats;
const storage_sim = @import("sim_runtime.zig");
const sim_fixture = @import("sim_fixture.zig");
const persistent_sim_fixture = @import("persistent_sim_fixture.zig");
const index_mod = @import("../index.zig");
const resource_manager_mod = @import("resource_manager.zig");
const segment_mod = @import("../segment.zig");
const inverted_mod = @import("../section/inverted.zig");
const introducer_mod = @import("../introducer.zig");
const roaring = @import("../encoding/roaring.zig");
const storage_sim_soak = builtin.is_test and @hasDecl(build_options, "storage_sim_soak") and build_options.storage_sim_soak;

var bench_persistent_publish_cache: std.atomic.Value(u8) = .init(0);

fn getenv(name: [*:0]const u8) ?[*:0]u8 {
    if (!builtin.link_libc) return null;
    return std.c.getenv(name);
}

fn envEnabled(name: [*:0]const u8) bool {
    const raw_z = getenv(name) orelse return false;
    const raw = std.mem.span(raw_z);
    return !(std.mem.eql(u8, raw, "0") or
        std.ascii.eqlIgnoreCase(raw, "false") or
        std.ascii.eqlIgnoreCase(raw, "no"));
}

fn benchPersistentPublishEnabled() bool {
    switch (bench_persistent_publish_cache.load(.monotonic)) {
        1 => return false,
        2 => return true,
        else => {},
    }
    const enabled = envEnabled("ANTFLY_BENCH_PERSISTENT_PUBLISH") or
        envEnabled("ANTFLY_BENCH_TEXT_METRICS") or
        envEnabled("ANTFLY_BENCH_TEXT_PROFILE");
    bench_persistent_publish_cache.store(if (enabled) 2 else 1, .monotonic);
    return enabled;
}

fn nsToMs(ns: u64) u64 {
    return ns / std.time.ns_per_ms;
}

pub const PersistentIndexOptions = struct {
    path: [*:0]const u8,
    io: ?std.Io = null,
    main_backend: MainBackend = .lsm,
    wal_backend: ?wal_mod.StorageBackend = null,
    /// Enroll immutable native text segments under the protected main LSM.
    directory_text: ?struct { parent: *const lsm_backend.WalProtection, index_name: []const u8 } = null,
    main_lsm_storage: ?lsm_backend.Storage = null,
    wal_storage: ?lsm_backend.Storage = null,
    main_lsm_options: lsm_backend.Options = .{ .flush_threshold = 1 },
    wal_lsm_options: lsm_backend.Options = .{},
    lsm_cache: ?*lsm_backend.Cache = null,
    lsm_root_generation: u64 = 0,
    read_only: bool = false,
    main_map_size: usize = 256 * 1024 * 1024, // 256MB default
    wal_map_size: usize = 64 * 1024 * 1024, // 64MB default
    main_no_sync: bool = false,
    main_no_meta_sync: bool = false,
    wal_no_sync: bool = false,
    main_commit_backend: CommitBackend = .sync,
    wal_commit_backend: CommitBackend = .adaptive,
    wal_group_commit_window_ns: u64 = 0,
    wal_group_commit_max_requests: usize = 64,
    wal_clock: storage_sim.Clock = storage_sim.real_clock,
    wal_commit_scheduler: storage_sim.CompletionScheduler = storage_sim.real_completion_scheduler,
    model_wal_commit_backend_completions: bool = false,
    /// Required when `main_backend == .native_catalog`. See
    /// `native_catalog_backend.Sink`.
    main_native_catalog_sink: ?NativeCatalogSink = null,
    /// A real host directory for bounded staging spill when this index has
    /// no `SegmentFileStore` (always true for `.native_catalog`, which
    /// publishes segments inline through the catalog sink instead of
    /// file-backed artifacts). Borrowed: the caller (Lite's `Handle`) must
    /// outlive this index. See `privateScratchDirectory`.
    scratch_dir: ?[]const u8 = null,
    /// A parent may strengthen scratch policy. Child LSM and catalog
    /// protections remain mandatory even for direct PersistentIndex opens.
    scratch_requires_encryption: bool = false,

    fn requiresProtectedScratch(self: *const PersistentIndexOptions) bool {
        return self.scratch_requires_encryption or self.directory_text != null or
            lsm_backend.Options.childrenRequireProtectedScratch(self) or
            NativeCatalogSink.protectScratch(self.main_native_catalog_sink);
    }

    pub fn resolvedWalBackend(self: PersistentIndexOptions) wal_mod.StorageBackend {
        return self.wal_backend orelse switch (self.main_backend) {
            .lsm_memory, .mem => .lsm_memory,
            .lsm => .lsm,
            // A `.native_catalog` publication (segment + metadata) is
            // already one atomic native transaction (see
            // `native_catalog_backend.zig`'s commit-through-sink design),
            // so there is no intermediate state for a separate recovery WAL
            // to protect. An in-memory WAL costs nothing and is never read.
            .native_catalog => .lsm_memory,
        };
    }
};

fn resolvedMainLsmOptions(opts: PersistentIndexOptions, memory_only: bool) lsm_backend.Options {
    var lsm_options = opts.main_lsm_options;
    lsm_options.backend.read_only = opts.read_only;
    if (opts.read_only) lsm_options.backend.create_if_missing = false;
    lsm_options.backend.durability = if (memory_only or opts.main_no_sync) .none else lsm_options.backend.durability;
    if (!memory_only) lsm_options.storage = opts.main_lsm_storage orelse lsm_options.storage;
    lsm_options.cache = opts.lsm_cache orelse lsm_options.cache;
    if (opts.lsm_root_generation != 0 and lsm_options.root_generation == 0) {
        lsm_options.root_generation = opts.lsm_root_generation;
    }
    return lsm_options;
}

test "persistent index defaults to lsm main backend" {
    const opts = PersistentIndexOptions{ .path = "" };
    try std.testing.expectEqual(MainBackend.lsm, opts.main_backend);
}

test "persistent index defaults to lsm wal backend" {
    const opts = PersistentIndexOptions{ .path = "" };
    try std.testing.expectEqual(wal_mod.StorageBackend.lsm, opts.resolvedWalBackend());
}

test "persistent index uses in-memory lsm wal backend for in-memory main stores" {
    try std.testing.expectEqual(wal_mod.StorageBackend.lsm_memory, (PersistentIndexOptions{
        .path = "",
        .main_backend = .mem,
    }).resolvedWalBackend());
    try std.testing.expectEqual(wal_mod.StorageBackend.lsm_memory, (PersistentIndexOptions{
        .path = "",
        .main_backend = .lsm_memory,
    }).resolvedWalBackend());
}

test "persistent index routes main lsm profile options" {
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(std.testing.allocator, .{
        .path = path,
        .main_backend = .lsm_memory,
        .main_lsm_options = .{ .flush_threshold = 77 },
    });
    defer idx.close();

    switch (idx.main_store_owner) {
        .lsm => |handle| try std.testing.expectEqual(@as(usize, 77), handle.backend.options.flush_threshold),
        else => return error.TestUnexpectedResult,
    }
}

test "persistent index routes wal lsm profile options" {
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(std.testing.allocator, .{
        .path = path,
        .main_backend = .lsm_memory,
        .wal_lsm_options = .{ .flush_threshold = 88 },
    });
    defer idx.close();

    switch (idx.wal.store_owner) {
        .lsm => |handle| try std.testing.expectEqual(@as(usize, 88), handle.backend.options.flush_threshold),
    }
}

pub const MainBackend = enum {
    mem,
    lsm_memory,
    lsm,
    /// Lite-only: the main backend (segment ranges, active segment set,
    /// generation metadata) is a view onto native `.aflite` index-catalog
    /// records (see `native_catalog_backend.zig`), committed as one native
    /// transaction per `MainTxn.commit()`, instead of an embedded LSM
    /// instance stored through a virtual filesystem. Requires
    /// `PersistentIndexOptions.main_native_catalog_sink`.
    native_catalog,
};

pub const NativeCatalogSink = native_catalog_backend.Sink;

pub const PersistentIndexStats = struct {
    wal: wal_mod.WalStats,
    main_commit: ?CommitStats,
};

pub const PersistentIndexMemoryStats = struct {
    segment_virtual_mapped_bytes: u64 = 0,
    segment_estimated_resident_bytes: u64 = 0,
    segment_recently_touched_bytes: u64 = 0,
    segment_cold_mapped_bytes: u64 = 0,
    segment_residency_evictions: u64 = 0,
};

const TextScopes = struct {
    main: lsm_backend.WalProtection,
    wal: lsm_backend.WalProtection,

    fn destroy(self: *TextScopes, alloc: Allocator) void {
        self.main.deinit();
        self.wal.deinit();
        alloc.destroy(self);
    }
};

const SegmentFileStore = struct {
    allocator: Allocator,
    root_dir: []u8,
    protection: ?protected_text.Protection = null,
    storage_owner: ?*storage_io.NativeStorage = null,
    storage: storage_io.Storage,

    fn open(
        allocator: Allocator,
        root_dir: []const u8,
        storage: ?storage_io.Storage,
        create_if_missing: bool,
        io_runtime: storage_io.RuntimeKind,
        native_storage_pool: ?*storage_io.NativeStoragePool,
    ) !SegmentFileStore {
        const owned_root = try allocator.dupe(u8, root_dir);
        errdefer allocator.free(owned_root);

        if (storage) |provided| {
            if (create_if_missing) {
                try provided.createDirPath(owned_root);
                // Segment publication fsyncs each immutable file and its
                // containing directory. Publish the directory entry itself
                // first so those acknowledged files remain reachable after a
                // crash that follows initial index creation.
                // Lite infers directories from their child records. Reopening
                // that virtual directory must not publish an empty mutation.
                if (!provided.vtable.virtual_directories)
                    try provided.syncParentAbsolute(owned_root);
            }
            return .{
                .allocator = allocator,
                .root_dir = owned_root,
                .storage = provided,
            };
        }

        const owner = try allocator.create(storage_io.NativeStorage);
        errdefer allocator.destroy(owner);
        owner.* = try storage_io.NativeStorage.initWithPool(allocator, io_runtime, native_storage_pool);
        errdefer owner.deinit();
        if (create_if_missing) {
            try owner.storage().createDirPath(owned_root);
            try owner.storage().syncParentAbsolute(owned_root);
        }

        return .{
            .allocator = allocator,
            .root_dir = owned_root,
            .storage_owner = owner,
            .storage = owner.storage(),
        };
    }

    fn close(self: *SegmentFileStore) void {
        if (self.protection) |*scope| scope.deinit();
        if (self.storage_owner) |owner| {
            owner.deinit();
            self.allocator.destroy(owner);
        }
        self.allocator.free(self.root_dir);
        self.* = undefined;
    }

    fn pathAlloc(self: *const SegmentFileStore, seg_id: u64) ![]u8 {
        return try std.fmt.allocPrint(self.allocator, "{s}/{d}.seg", .{ self.root_dir, seg_id });
    }

    fn mapFile(self: *SegmentFileStore, path: []const u8) ![]align(std.heap.page_size_min) u8 {
        if (comptime builtin.os.tag == .freestanding) return error.Unsupported;
        if (self.protection != null) return error.LsmProtectionModeMismatch;
        const owner = self.storage_owner orelse return error.Unsupported;
        var permit = try owner.acquireFdPermit();
        defer permit.release();
        return try mapSegmentFile(path);
    }

    fn publish(self: *SegmentFileStore, seg_id: u64, bytes: []const u8) !index_mod.SegmentData {
        return try self.publishImpl(seg_id, bytes, true);
    }

    /// Re-materializes an already committed segment. A failed replacement
    /// must retain whichever final path is present so the committed inline
    /// bytes can be retried on the next open.
    fn publishExisting(self: *SegmentFileStore, seg_id: u64, bytes: []const u8) !index_mod.SegmentData {
        return try self.publishImpl(seg_id, bytes, false);
    }

    fn publishImpl(self: *SegmentFileStore, seg_id: u64, bytes: []const u8, delete_final_on_error: bool) !index_mod.SegmentData {
        const path = try self.pathAlloc(seg_id);
        defer self.allocator.free(path);
        errdefer if (delete_final_on_error) self.delete(seg_id);
        if (self.protection) |*scope| return .fromNative(try protected_text.publish(self.allocator, self.storage, path, scope, seg_id, bytes));

        if (comptime builtin.os.tag != .freestanding) {
            if (self.storage_owner) |owner| {
                var admission = try NativeSegmentPublicationAdmission.init(owner);
                defer admission.deinit();
                var writer = try admission.beginAtomicWrite(self.allocator, path);
                var active = true;
                defer if (active) writer.abort();
                try writer.appendSlice(bytes);
                active = false;
                writer.finish() catch |err| {
                    std.log.warn("text segment atomic finish failed: {s}", .{@errorName(err)});
                    return err;
                };
                return .fromMapped(try admission.mapFile(path));
            }
        }

        var writer = try self.storage.beginAtomicWrite(self.allocator, path);
        var active = true;
        defer if (active) writer.abort();
        if (writer.vtable.finish_source != null or writer.vtable.finish_mapped != null) writer.setCacheIntent(.cold_sequential);
        try writer.appendSlice(bytes);
        active = false;
        if (writer.vtable.finish_source != null) return .fromNative(try writer.finishSource());
        if (writer.vtable.finish_mapped != null) return .fromMappedArtifact(try writer.finishMapped());
        writer.finish() catch |err| {
            // The atomic writer preserves the previously published segment on
            // failure and the caller receives the error for retry/rollback.
            // This is an operational write failure, not an invariant breach.
            if (builtin.os.tag != .freestanding) std.log.warn("text segment atomic finish failed: {s}", .{@errorName(err)});
            return err;
        };

        if (self.storage.vtable.open_leased_immutable_source != null or self.storage.vtable.map_immutable_artifact != null)
            return self.openPublishedSource(path, seg_id);
        return .fromOwnedHeap(try self.allocator.dupe(u8, bytes));
    }

    fn beginWrite(self: *const SegmentFileStore, allocator: Allocator, path: []const u8, id: u64) !storage_io.AtomicWriteSink {
        if (self.protection) |*scope| return protected_text.begin(allocator, self.allocator, self.storage, path, scope, id);
        return self.storage.beginAtomicWrite(allocator, path);
    }

    // A writer can finish without returning a source. Reopen under the
    // same segment identity as cold recovery before trying raw storage.
    fn openPublishedSource(self: *SegmentFileStore, path: []const u8, seg_id: u64) !index_mod.SegmentData {
        if (self.protection) |*scope|
            return .fromNative(try protected_text.open(self.allocator, self.storage, path, scope, seg_id));
        if (self.storage.vtable.open_leased_immutable_source != null)
            return .fromNative(try self.storage.openLeasedImmutableSource(self.allocator, path));
        if (self.storage.vtable.map_immutable_artifact != null)
            return .fromMappedArtifact(try self.storage.mapImmutableArtifact(self.allocator, path));
        return error.Unsupported;
    }

    fn delete(self: *SegmentFileStore, seg_id: u64) void {
        self.deleteChecked(seg_id) catch |err| {
            if (err == error.EnrichmentWaitCanceled or err == error.Canceled) return;
            if (builtin.os.tag != .freestanding) {
                std.log.warn("text segment cleanup failed segment={d}: {s}", .{ seg_id, @errorName(err) });
            }
        };
    }

    fn deleteChecked(self: *SegmentFileStore, seg_id: u64) !void {
        const path = try self.pathAlloc(seg_id);
        defer self.allocator.free(path);
        self.storage.deleteFileAbsolute(path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
    }

    // Only the recovered native writer can prove that no builder owns a
    // staging name. Never infer a published segment from uncommitted bytes.
    fn discardInterruptedPublications(self: *SegmentFileStore, io: std.Io) !void {
        if (comptime builtin.os.tag == .freestanding) return;
        const owner = self.storage_owner orelse return;
        var removed = false;
        {
            var permit = try owner.acquireFdPermit();
            defer permit.release();
            const dir = try std.Io.Dir.cwd().openDir(io, self.root_dir, .{ .iterate = true, .follow_symlinks = false });
            defer dir.close(io);
            var iter = dir.iterate();
            while (try iter.next(io)) |entry| {
                if (entry.kind != .file) continue;
                const base = storage_io.atomicSiblingTarget(entry.name) orelse continue;
                if (@import("generation_publication.zig").fileGeneration(base, "", ".seg", 1) == null) continue;
                dir.deleteFile(io, entry.name) catch |err| switch (err) {
                    error.FileNotFound => continue,
                    else => return err,
                };
                removed = true;
            }
        }
        // Release the directory permit before acquiring one to persist it.
        if (removed) try self.syncDeletes();
    }

    fn syncDeletes(self: *SegmentFileStore) !void {
        // All segment files share one parent. Passing any child path asks the
        // storage implementation to persist that directory's namespace state.
        const sentinel_path = try self.pathAlloc(0);
        defer self.allocator.free(sentinel_path);
        try self.storage.syncParentAbsolute(sentinel_path);
    }
};

/// Reserves the writer and mmap descriptor slots as one publication admission
/// before any expensive segment construction begins. The writer consumes one
/// permit; the second remains held across rename and the final mmap open.
const NativeSegmentPublicationAdmission = struct {
    owner: *storage_io.NativeStorage,
    writer_permit: storage_io.NativeFdPermit,
    map_permit: storage_io.NativeFdPermit,

    fn init(owner: *storage_io.NativeStorage) !NativeSegmentPublicationAdmission {
        var map_permit = try owner.acquireFdPermits(2);
        errdefer map_permit.release();
        const writer_permit = try map_permit.splitOne();
        return .{
            .owner = owner,
            .writer_permit = writer_permit,
            .map_permit = map_permit,
        };
    }

    fn deinit(self: *NativeSegmentPublicationAdmission) void {
        self.writer_permit.release();
        self.map_permit.release();
        self.* = undefined;
    }

    fn beginAtomicWrite(self: *NativeSegmentPublicationAdmission, allocator: Allocator, path: []const u8) !storage_io.AtomicWriteSink {
        return try self.owner.beginAtomicWriteWithPermit(allocator, path, &self.writer_permit);
    }

    fn mapFile(self: *NativeSegmentPublicationAdmission, path: []const u8) ![]align(std.heap.page_size_min) u8 {
        try self.owner.validateFdPermit(&self.map_permit);
        return try mapSegmentFile(path);
    }
};

const RetiredSegmentFileDeleter = struct {
    const RetryEntry = struct {
        seg_id: u64,
        failure_count: u8 = 0,
        next_attempt_ns: u64 = 0,
    };

    // Keep retirement maintenance below a small, deterministic foreground
    // budget. Inspection is memory-only; attempts may issue filesystem calls.
    const retry_attempts_per_boundary: usize = 8;
    const retry_inspections_per_boundary: usize = 64;
    const ready_capacity = 256;
    const Page = struct {
        ids: [ready_capacity]u64 = undefined,
        next: ?*Page = null,
        start: usize = 0,
        end: usize = 0,
    };
    const ready_per_boundary = 8;
    const completed_markers_per_boundary: usize = 64;
    const retry_base_delay_ns: u64 = 10 * std.time.ns_per_ms;
    const retry_max_delay_ns: u64 = 5 * std.time.ns_per_s;

    allocator: Allocator,
    root_dir: []u8,
    storage: storage_io.Storage,
    native_storage_lease: ?storage_io.NativeStorage.Lease = null,
    refs: std.atomic.Value(usize) = .init(1),
    // The last segment reader may be an interactive statement. Transfer
    // ownership to the existing maintenance lane without allocating or
    // contending on the I/O lock. Only final releases enter this FIFO.
    ready_mu: std.atomic.Mutex = .unlocked,
    ready_head: ?*Page = null,
    ready_tail: ?*Page = null,
    spare: ?*Page = null,
    // Available counts unused tail slots and spare pages. Reserved counts
    // both prepared retirements and outstanding physical segment pins.
    available: usize = 0,
    reserved: usize = 0,
    ready_len: std.atomic.Value(usize) = .init(0),
    ready_state: enum { accepting, closed, disarmed } = .accepting,
    drain_mu: std.atomic.Mutex = .unlocked,
    delete_mu: std.atomic.Mutex = .unlocked,
    delete_enabled: bool = true,
    completed_ids: std.ArrayListUnmanaged(u64) = .empty,
    completed_positions: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    retry_entries: std.ArrayListUnmanaged(RetryEntry) = .empty,
    retry_positions: std.AutoHashMapUnmanaged(u64, usize) = .empty,
    retry_cursor: usize = 0,
    retry_attempts: u64 = 0,
    retry_failures: u64 = 0,

    fn init(allocator: Allocator, store: *const SegmentFileStore) !*RetiredSegmentFileDeleter {
        const deleter = try allocator.create(RetiredSegmentFileDeleter);
        errdefer allocator.destroy(deleter);
        var native_storage_lease: ?storage_io.NativeStorage.Lease = null;
        errdefer if (native_storage_lease) |*lease| lease.deinit();
        if (store.storage_owner) |owner| native_storage_lease = try owner.acquireLease();
        deleter.* = .{
            .allocator = allocator,
            .root_dir = try allocator.dupe(u8, store.root_dir),
            .storage = if (native_storage_lease) |*lease| lease.storage() else store.storage,
            .native_storage_lease = native_storage_lease,
        };
        return deleter;
    }

    fn retain(ptr: *anyopaque) void {
        const self: *RetiredSegmentFileDeleter = @ptrCast(@alignCast(ptr));
        const previous = self.refs.fetchAdd(1, .monotonic);
        std.debug.assert(previous > 0);
    }

    fn release(self: *RetiredSegmentFileDeleter) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const allocator = self.allocator;
        freePages(allocator, self.ready_head);
        freePages(allocator, self.spare);
        self.completed_ids.deinit(allocator);
        self.completed_positions.deinit(allocator);
        self.retry_entries.deinit(allocator);
        self.retry_positions.deinit(allocator);
        if (self.native_storage_lease) |*lease| lease.deinit();
        allocator.free(self.root_dir);
        allocator.destroy(self);
    }

    fn releaseContext(ptr: *anyopaque) void {
        const self: *RetiredSegmentFileDeleter = @ptrCast(@alignCast(ptr));
        self.release();
    }

    /// A modeled crash rolls storage back before the old in-memory generation
    /// is released. Cleanup callbacks retained by that generation must never
    /// unlink files from the restored generation, even if a snapshot is
    /// released concurrently with teardown.
    fn disarm(self: *RetiredSegmentFileDeleter) void {
        platform_sync.lockYielding(&self.ready_mu);
        self.ready_state = .disarmed;
        self.ready_len.store(0, .release);
        self.ready_mu.unlock();
        // Fence a delete that was already transferred to the consumer.
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        self.delete_enabled = false;
    }

    fn isDisarmed(self: *RetiredSegmentFileDeleter) bool {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        return !self.delete_enabled;
    }

    fn snapshotCompletedIds(self: *RetiredSegmentFileDeleter, allocator: Allocator, max_count: usize) ![]u64 {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        const count = @min(max_count, self.completed_ids.items.len);
        return try allocator.dupe(u64, self.completed_ids.items[0..count]);
    }

    fn acknowledgeCompletedId(self: *RetiredSegmentFileDeleter, seg_id: u64) void {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        self.removeCompletedLocked(seg_id);
    }

    fn appendCompletedLocked(self: *RetiredSegmentFileDeleter, seg_id: u64) !void {
        const position = try self.completed_positions.getOrPut(self.allocator, seg_id);
        if (position.found_existing) return;
        errdefer _ = self.completed_positions.remove(seg_id);
        position.value_ptr.* = self.completed_ids.items.len;
        try self.completed_ids.append(self.allocator, seg_id);
    }

    fn removeCompletedLocked(self: *RetiredSegmentFileDeleter, seg_id: u64) void {
        const removed = self.completed_positions.fetchRemove(seg_id) orelse return;
        const position = removed.value;
        const last_position = self.completed_ids.items.len - 1;
        const moved_id = self.completed_ids.items[last_position];
        _ = self.completed_ids.swapRemove(position);
        if (position != last_position) self.completed_positions.getPtr(moved_id).?.* = position;
    }

    fn enqueueRetryLocked(self: *RetiredSegmentFileDeleter, seg_id: u64) !void {
        const position = try self.retry_positions.getOrPut(self.allocator, seg_id);
        if (position.found_existing) return;
        errdefer _ = self.retry_positions.remove(seg_id);
        position.value_ptr.* = self.retry_entries.items.len;
        try self.retry_entries.append(self.allocator, .{ .seg_id = seg_id });
    }

    fn enqueueRetry(self: *RetiredSegmentFileDeleter, seg_id: u64) !void {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        if (!self.delete_enabled) return;
        try self.enqueueRetryLocked(seg_id);
    }

    fn removeRetryLocked(self: *RetiredSegmentFileDeleter, seg_id: u64) void {
        const removed = self.retry_positions.fetchRemove(seg_id) orelse return;
        const position = removed.value;
        const last_position = self.retry_entries.items.len - 1;
        const moved_entry = self.retry_entries.items[last_position];
        _ = self.retry_entries.swapRemove(position);
        if (position != last_position) self.retry_positions.getPtr(moved_entry.seg_id).?.* = position;
        if (self.retry_entries.items.len == 0) {
            self.retry_cursor = 0;
        } else {
            self.retry_cursor %= self.retry_entries.items.len;
        }
    }

    fn retryDelayNs(failure_count: u8) u64 {
        const exponent: u6 = @intCast(@min(@as(u8, 9), failure_count -| 1));
        return @min(retry_base_delay_ns << exponent, retry_max_delay_ns);
    }

    /// Record a stale retirement marker for a segment which is still active.
    /// Any queued unlink must be cancelled before the marker is cleared.
    fn completeWithoutDelete(self: *RetiredSegmentFileDeleter, seg_id: u64) !void {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        if (!self.delete_enabled) return;
        self.removeRetryLocked(seg_id);
        try self.appendCompletedLocked(seg_id);
    }

    /// Attempt one unlink and retain failures in the live owner. The durable
    /// retirement marker remains authoritative if even queue allocation fails.
    fn deleteOrQueue(self: *RetiredSegmentFileDeleter, seg_id: u64) !void {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        if (!self.delete_enabled) return;

        const path = self.pathAlloc(seg_id) catch {
            try self.enqueueRetryLocked(seg_id);
            return;
        };
        defer self.allocator.free(path);
        const wal_trace_scope = wal_trace.scope(.artifact_cleanup);
        defer wal_trace_scope.end();
        self.storage.deleteFileAbsolute(path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => {
                try self.enqueueRetryLocked(seg_id);
                if (builtin.os.tag != .freestanding) {
                    std.log.warn("retired text segment cleanup deferred segment={d}: {s}", .{ seg_id, @errorName(err) });
                }
                return;
            },
        };
        try self.appendCompletedLocked(seg_id);
        self.removeRetryLocked(seg_id);
    }

    fn retryFailedDeletes(self: *RetiredSegmentFileDeleter) void {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        if (!self.delete_enabled) return;

        const now_ns = platform_time.monotonicNs();
        const inspection_limit = @min(retry_inspections_per_boundary, self.retry_entries.items.len);
        var inspections: usize = 0;
        var attempts: usize = 0;
        while (inspections < inspection_limit and
            attempts < retry_attempts_per_boundary and
            self.retry_entries.items.len > 0)
        {
            const position = self.retry_cursor % self.retry_entries.items.len;
            const entry = &self.retry_entries.items[position];
            inspections += 1;
            if (entry.next_attempt_ns > now_ns) {
                self.retry_cursor = (position + 1) % self.retry_entries.items.len;
                continue;
            }

            const seg_id = entry.seg_id;
            attempts += 1;
            self.retry_attempts +|= 1;
            const path = self.pathAlloc(seg_id) catch {
                entry.failure_count +|= 1;
                entry.next_attempt_ns = now_ns +| retryDelayNs(entry.failure_count);
                self.retry_failures +|= 1;
                self.retry_cursor = (position + 1) % self.retry_entries.items.len;
                continue;
            };
            const delete_result = self.storage.deleteFileAbsolute(path);
            self.allocator.free(path);
            delete_result catch |err| switch (err) {
                error.FileNotFound => {},
                else => {
                    entry.failure_count +|= 1;
                    entry.next_attempt_ns = now_ns +| retryDelayNs(entry.failure_count);
                    self.retry_failures +|= 1;
                    self.retry_cursor = (position + 1) % self.retry_entries.items.len;
                    continue;
                },
            };
            self.appendCompletedLocked(seg_id) catch {
                entry.failure_count +|= 1;
                entry.next_attempt_ns = now_ns +| retryDelayNs(entry.failure_count);
                self.retry_failures +|= 1;
                self.retry_cursor = (position + 1) % self.retry_entries.items.len;
                continue;
            };
            self.removeRetryLocked(seg_id);
            if (self.retry_entries.items.len > 0) self.retry_cursor = position % self.retry_entries.items.len;
        }
    }

    fn hasRetirementWork(self: *RetiredSegmentFileDeleter) bool {
        platform_sync.lockYielding(&self.delete_mu);
        defer self.delete_mu.unlock();
        return self.completed_ids.items.len != 0 or self.retry_entries.items.len != 0;
    }

    fn cleanup(self: *RetiredSegmentFileDeleter) index_mod.RetiredSegmentCleanup {
        return .{
            .ptr = self,
            .delete = delete,
            .reserve = reserve,
            .cancel = cancel,
            .retain_context = retain,
            .release_context = releaseContext,
        };
    }

    fn pathAlloc(self: *const RetiredSegmentFileDeleter, seg_id: u64) ![]u8 {
        return try std.fmt.allocPrint(self.allocator, "{s}/{d}.seg", .{ self.root_dir, seg_id });
    }

    fn freePages(a: Allocator, head: ?*Page) void {
        var next = head;
        while (next) |page| {
            next = page.next;
            a.destroy(page);
        }
    }

    fn reserve(ptr: *anyopaque, count: usize) !void {
        const self: *RetiredSegmentFileDeleter = @ptrCast(@alignCast(ptr));
        // Grow outside the producer mutex. A concurrent admission can move
        // the target, so recheck capacity after every allocation.
        var pages: ?*Page = null;
        var last: ?*Page = null;
        var added: usize = 0;
        errdefer freePages(self.allocator, pages);
        while (true) {
            platform_sync.lockYielding(&self.ready_mu);
            if (self.ready_state != .accepting) {
                self.ready_mu.unlock();
                return error.IndexClosed;
            }
            const deficit = count -| (self.available - self.reserved);
            if (deficit <= added) {
                if (last) |end| {
                    end.next = self.spare;
                    self.spare = pages;
                    self.available += added;
                }
                self.reserved += count;
                self.ready_mu.unlock();
                return;
            }
            self.ready_mu.unlock();
            while (added < deficit) {
                const page = try self.allocator.create(Page);
                page.* = .{ .next = pages };
                if (last == null) last = page;
                pages = page;
                added += ready_capacity;
            }
        }
    }

    fn cancel(ptr: *anyopaque, count: usize) void {
        const self: *RetiredSegmentFileDeleter = @ptrCast(@alignCast(ptr));
        platform_sync.lockYielding(&self.ready_mu);
        self.reserved -= count;
        self.ready_mu.unlock();
        self.trimSpare();
    }

    fn trimSpare(self: *RetiredSegmentFileDeleter) void {
        while (true) {
            platform_sync.lockYielding(&self.ready_mu);
            if (self.spare == null or self.available - self.reserved < 2 * ready_capacity) {
                self.ready_mu.unlock();
                return;
            }
            const page = self.spare.?;
            self.spare = page.next;
            self.available -= ready_capacity;
            self.ready_mu.unlock();
            self.allocator.destroy(page);
        }
    }

    fn delete(ptr: *anyopaque, seg_id: u64) void {
        const self: *RetiredSegmentFileDeleter = @ptrCast(@alignCast(ptr));
        platform_sync.lockYielding(&self.ready_mu);
        self.reserved -= 1;
        switch (self.ready_state) {
            .accepting => {
                if (self.ready_tail == null or self.ready_tail.?.end == ready_capacity) {
                    const page = self.spare.?;
                    self.spare = page.next;
                    page.next = null;
                    if (self.ready_tail) |tail| tail.next = page else self.ready_head = page;
                    self.ready_tail = page;
                }
                const tail = self.ready_tail.?;
                tail.ids[tail.end] = seg_id;
                tail.end += 1;
                self.available -= 1;
                _ = self.ready_len.fetchAdd(1, .release);
                self.ready_mu.unlock();
            },
            .closed => {
                self.ready_mu.unlock();
                // Only a retained native lease outlives its storage owner.
                if (self.native_storage_lease != null) self.unlinkRetired(seg_id);
            },
            .disarmed => self.ready_mu.unlock(),
        }
    }

    fn takeReady(self: *RetiredSegmentFileDeleter) ?u64 {
        platform_sync.lockYielding(&self.ready_mu);
        defer self.ready_mu.unlock();
        const count = self.ready_len.load(.monotonic);
        if (count == 0) return null;
        const page = self.ready_head.?;
        const id = page.ids[page.start];
        page.start += 1;
        if (page.start == page.end) {
            self.ready_head = page.next;
            if (self.ready_head == null) self.ready_tail = null;
            self.available += page.end;
            page.start = 0;
            page.end = 0;
            page.next = self.spare;
            self.spare = page;
        }
        self.ready_len.store(count - 1, .release);
        return id;
    }

    fn drainReady(self: *RetiredSegmentFileDeleter, limit: usize) usize {
        var drained: usize = 0;
        while (drained < limit) : (drained += 1) {
            const id = self.takeReady() orelse break;
            self.unlinkRetired(id);
        }
        self.trimSpare();
        return drained;
    }

    fn closeQueue(self: *RetiredSegmentFileDeleter) void {
        platform_sync.lockYielding(&self.ready_mu);
        if (self.ready_state == .accepting) self.ready_state = .closed;
        self.ready_mu.unlock();
        platform_sync.lockYielding(&self.drain_mu);
        defer self.drain_mu.unlock();
        _ = self.drainReady(self.ready_len.load(.acquire));
    }

    fn unlinkRetired(self: *RetiredSegmentFileDeleter, seg_id: u64) void {
        self.deleteOrQueue(seg_id) catch |err| {
            if (builtin.os.tag != .freestanding) {
                std.log.warn("retired text segment cleanup could not be queued segment={d}: {s}", .{ seg_id, @errorName(err) });
            }
        };
    }
};

const AtomicSegmentSink = struct {
    allocator: Allocator,
    writer: *storage_io.AtomicWriteSink,
    append_buffer: std.ArrayListUnmanaged(u8) = .empty,

    const append_buffer_bytes: usize = 1024 * 1024;

    fn init(allocator: Allocator, writer: *storage_io.AtomicWriteSink) AtomicSegmentSink {
        return .{ .allocator = allocator, .writer = writer };
    }

    fn deinit(self: *AtomicSegmentSink) void {
        self.append_buffer.deinit(self.allocator);
    }

    fn flush(self: *AtomicSegmentSink) !void {
        if (self.append_buffer.items.len == 0) return;
        try self.writer.appendSlice(self.append_buffer.items);
        self.append_buffer.clearRetainingCapacity();
    }

    fn sink(self: *AtomicSegmentSink) segment_mod.SegmentSink {
        return .{
            .ptr = self,
            .vtable = &atomic_segment_sink_vtable,
        };
    }

    fn len(ptr: *anyopaque) usize {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        return self.writer.len() + self.append_buffer.items.len;
    }

    fn appendSlice(ptr: *anyopaque, bytes: []const u8) !void {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        var remaining = bytes;
        while (remaining.len > 0) {
            if (self.append_buffer.items.len == 0 and remaining.len >= append_buffer_bytes) {
                const direct_len = remaining.len - (remaining.len % append_buffer_bytes);
                try self.writer.appendSlice(remaining[0..direct_len]);
                remaining = remaining[direct_len..];
                continue;
            }

            try self.append_buffer.ensureTotalCapacity(self.allocator, append_buffer_bytes);
            const available = append_buffer_bytes - self.append_buffer.items.len;
            const take = @min(available, remaining.len);
            try self.append_buffer.appendSlice(self.allocator, remaining[0..take]);
            remaining = remaining[take..];
            if (self.append_buffer.items.len == append_buffer_bytes) try self.flush();
        }
    }

    fn appendByte(ptr: *anyopaque, byte: u8) !void {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        const one = [1]u8{byte};
        try appendSlice(self, &one);
    }

    fn appendNTimes(ptr: *anyopaque, byte: u8, count: usize) !void {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        var buf: [4096]u8 = undefined;
        @memset(&buf, byte);
        var remaining = count;
        while (remaining > 0) {
            const n = @min(remaining, buf.len);
            try appendSlice(self, buf[0..n]);
            remaining -= n;
        }
    }

    fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        const buffer_start = self.writer.len();
        if (offset >= buffer_start and bytes.len <= self.append_buffer.items.len and offset - buffer_start <= self.append_buffer.items.len - bytes.len) {
            const relative = offset - buffer_start;
            @memcpy(self.append_buffer.items[relative..][0..bytes.len], bytes);
            return;
        }
        try self.flush();
        try self.writer.writeAt(offset, bytes);
    }

    fn residentBytes(ptr: *anyopaque) usize {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        return self.append_buffer.capacity;
    }

    fn crc32Prefix(ptr: *anyopaque, len_prefix: usize) !u32 {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        try self.flush();
        return try self.writer.crc32Prefix(len_prefix);
    }

    fn crc32Range(ptr: *anyopaque, offset: usize, range_len: usize) !u32 {
        const self: *AtomicSegmentSink = @ptrCast(@alignCast(ptr));
        try self.flush();
        return try self.writer.crc32Range(offset, range_len);
    }
};

const atomic_segment_sink_vtable = segment_mod.SegmentSink.VTable{
    .len = AtomicSegmentSink.len,
    .append_slice = AtomicSegmentSink.appendSlice,
    .append_byte = AtomicSegmentSink.appendByte,
    .append_ntimes = AtomicSegmentSink.appendNTimes,
    .write_at = AtomicSegmentSink.writeAt,
    .crc32_prefix = AtomicSegmentSink.crc32Prefix,
    .crc32_range = AtomicSegmentSink.crc32Range,
    .resident_bytes = AtomicSegmentSink.residentBytes,
};

fn walCommitBackendForOptions(backend: CommitBackend) wal_mod.CommitBackend {
    return switch (backend) {
        .sync => .sync,
        .worker_thread => .worker_thread,
        .async_io => .async_io,
        .adaptive => .adaptive,
    };
}

pub const SegmentKeyRange = struct {
    seg_id: u64,
    min_doc_key: []u8,
    max_doc_key: []u8,

    pub fn deinit(self: *SegmentKeyRange, alloc: Allocator) void {
        alloc.free(self.min_doc_key);
        alloc.free(self.max_doc_key);
        self.* = undefined;
    }
};

pub const SegmentSplitClass = enum {
    left_only,
    right_only,
    mixed,
};

pub const SegmentSplitPlanEntry = struct {
    seg_id: u64,
    min_doc_key: []u8,
    max_doc_key: []u8,
    class: SegmentSplitClass,

    pub fn deinit(self: *SegmentSplitPlanEntry, alloc: Allocator) void {
        alloc.free(self.min_doc_key);
        alloc.free(self.max_doc_key);
        self.* = undefined;
    }
};

pub const SegmentHandoffResult = struct {
    transferred_segments: usize,
    doc_keys: [][]u8,

    pub fn deinit(self: *SegmentHandoffResult, alloc: Allocator) void {
        for (self.doc_keys) |key| alloc.free(key);
        alloc.free(self.doc_keys);
        self.* = undefined;
    }
};

pub const StoredSegment = struct {
    seg_id: u64,
    segment_bytes: []u8,
    deletion_bitmap_bytes: ?[]u8,

    pub fn deinit(self: *StoredSegment, alloc: Allocator) void {
        alloc.free(self.segment_bytes);
        if (self.deletion_bitmap_bytes) |bytes| alloc.free(bytes);
        self.* = undefined;
    }
};

pub const PreparedMergeSegment = struct {
    id: u64,
    data: index_mod.SegmentData,
    key_range: SegmentKeyRange,
    /// Owns the prepared list and key-range metadata. It must remain alive
    /// until the prepared merge is either published or discarded.
    staging_alloc: Allocator,

    pub fn deinit(self: *PreparedMergeSegment, data_alloc: Allocator) void {
        self.data.deinit(data_alloc);
        self.key_range.deinit(self.staging_alloc);
        self.* = undefined;
    }
};

/// Meta keys in persistent storage.
const meta_committed_lsn = "committed_lsn";
pub const meta_repair_merge_width = "text_repair_merge_width_v1";
const meta_rebuild_cursor = "rebuild_snapshot_cursor";
const meta_next_seg_id = "next_seg_id";
/// Segment ids a native catalog index reserves at the tip per commit.
const segment_id_reservation_block: u64 = 64;
/// A rebuild's version allocator: its cut and next document number
/// (`reserveRebuildVersions`). Cleared when the index is reset.
const meta_rebuild_versions = "rebuild_versions";
/// `text_storage_format_versions` once every copy carries a version and the
/// doc map and dead set decide liveness (see `DocVersion`). A native catalog
/// index without it is rebuilt (`needs_version_rebuild`).
const meta_text_storage_format = "text_storage_format";
const text_storage_format_versions: u32 = 2;
const meta_active_segments = "active_segments";
const meta_active_segment_prefix = "active_segment:";
const meta_retired_segment_prefix = "retired_segment:";
const meta_segment_range_prefix = "segment_range:";
pub const text_projection_provenance_meta_key = "text_projection_provenance";
const segments_db_name = "segments";
const meta_db_name = "meta";
const deletions_db_name = "deletions";

fn persistentStorageIo(runtime_io: ?std.Io) std.Io {
    return runtime_io orelse if (comptime @import("builtin").os.tag == .freestanding)
        .failing
    else
        std.Io.Threaded.global_single_threaded.io();
}

test "persistent storage contention yields through borrowed IO during cancellation cleanup" {
    const Probe = struct {
        index: *PersistentIndex,
        waits: usize = 0,
        wakes: usize = 0,
        io: std.Io = undefined,

        fn wait(ptr: ?*anyopaque, _: *const u32, _: u32) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.waits += 1;
            self.index.unlockStorage();
        }

        fn wake(ptr: ?*anyopaque, _: *const u32, _: u32) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.wakes += 1;
        }
    };
    var index: PersistentIndex = undefined;
    var mutex: std.Io.Mutex = .init;
    index.storage_mu = &mutex;
    var probe = Probe{ .index = &index };
    var vtable: std.Io.VTable = undefined;
    vtable.futexWaitUncancelable = Probe.wait;
    vtable.futexWake = Probe.wake;
    probe.io = .{ .userdata = &probe, .vtable = &vtable };
    index.io = probe.io;
    try std.testing.expect(index.storage_mu.tryLock());
    index.lockStorage();
    index.unlockStorage();
    try std.testing.expectEqual(@as(usize, 1), probe.waits);
    try std.testing.expectEqual(@as(usize, 2), probe.wakes);
}

const MainKeyspace = enum {
    segments,
    meta,
    deletions,
    /// Each key's current version (see `DocVersion`); read only at the tip,
    /// never mirrored (`native_catalog_backend.tip_namespace`).
    docmap,
    /// A commit's `native_catalog_backend.Resolver`; never stored.
    resolve,
    /// Superseded and deleted versions (see `DeadVersions`).
    dead,
    /// Level-0 segments: one per inline write, keyed by its first version
    /// (`l0SegmentId`), folded away by merges.
    l0,
};

fn mapRuntimeNamespace(namespace: backend_types.Namespace) !MainKeyspace {
    if (namespace.name == null) return .meta;
    if (std.mem.eql(u8, namespace.name.?, "segments")) return .segments;
    if (std.mem.eql(u8, namespace.name.?, "meta")) return .meta;
    if (std.mem.eql(u8, namespace.name.?, "deletions")) return .deletions;
    if (std.mem.eql(u8, namespace.name.?, dead_namespace)) return .dead;
    if (std.mem.eql(u8, namespace.name.?, l0_namespace)) return .l0;
    if (std.mem.eql(u8, namespace.name.?, native_catalog_backend.tip_namespace)) return .docmap;
    if (std.mem.eql(u8, namespace.name.?, native_catalog_backend.resolve_namespace)) return .resolve;
    return error.InvalidNamespace;
}

fn runtimeNamespace(keyspace: MainKeyspace) backend_types.Namespace {
    return switch (keyspace) {
        .segments => .{ .name = "segments" },
        .meta => .{ .name = "meta" },
        .deletions => .{ .name = "deletions" },
        .dead => .{ .name = dead_namespace },
        .l0 => .{ .name = l0_namespace },
        .docmap => .{ .name = native_catalog_backend.tip_namespace },
        .resolve => .{ .name = native_catalog_backend.resolve_namespace },
    };
}

const MainStoreOwner = union(enum) {
    mem: *mem_backend.Backend,
    lsm: lsm_backend.BackendHandle,
    native_catalog: *native_catalog_backend.Backend,

    fn close(self: *MainStoreOwner, alloc: Allocator) void {
        switch (self.*) {
            .mem => |backend| {
                backend.close();
                alloc.destroy(backend);
            },
            .lsm => |*handle| handle.close(),
            .native_catalog => |backend| {
                backend.close();
                alloc.destroy(backend);
            },
        }
        self.* = undefined;
    }

    fn abandonAfterCrash(self: *MainStoreOwner, alloc: Allocator) void {
        switch (self.*) {
            .mem => |backend| {
                backend.close();
                alloc.destroy(backend);
            },
            .lsm => |*handle| handle.abandonAfterCrash(),
            .native_catalog => |backend| {
                // Every `.native_catalog` commit is already durable before
                // this backend's in-memory mirror is published (see
                // `native_catalog_backend.zig`'s `NamespaceTxn.commit`), so
                // there is nothing to roll back here beyond an ordinary close.
                backend.close();
                alloc.destroy(backend);
            },
        }
        self.* = undefined;
    }

    fn sync(self: *MainStoreOwner, force: bool) !void {
        switch (self.*) {
            .mem, .native_catalog => {},
            .lsm => |*handle| try handle.backend.sync(force),
        }
    }

    fn lsmMaintenanceScore(self: *const MainStoreOwner) u64 {
        return switch (self.*) {
            .mem, .native_catalog => 0,
            .lsm => |handle| handle.backend.maintenanceScore(),
        };
    }

    fn snapshotLsmMaintenanceStats(self: *const MainStoreOwner) ?lsm_backend.Backend.MaintenanceStats {
        return switch (self.*) {
            .mem, .native_catalog => null,
            .lsm => |handle| handle.backend.snapshotMaintenanceStats(),
        };
    }

    fn snapshotLsmWriteStats(self: *const MainStoreOwner) ?lsm_backend.Backend.WriteStats {
        return switch (self.*) {
            .mem, .native_catalog => null,
            .lsm => |handle| handle.backend.snapshotWriteStats(),
        };
    }

    fn snapshotLsmOpenStats(self: *const MainStoreOwner) ?lsm_backend.Backend.OpenStats {
        return switch (self.*) {
            .mem, .native_catalog => null,
            .lsm => |handle| handle.backend.snapshotOpenStats(),
        };
    }

    fn checkpointLsmWalAfterDurableBoundary(self: *MainStoreOwner) !void {
        switch (self.*) {
            .mem, .native_catalog => {},
            .lsm => |handle| try handle.backend.checkpointWalAfterDurableBoundary(),
        }
    }

    fn pinNativeCheckpoint(self: *MainStoreOwner) !lsm_backend.Backend.NativeCheckpoint {
        return switch (self.*) {
            .mem, .native_catalog => error.Unsupported,
            .lsm => |*handle| try handle.backend.pinNativeCheckpoint(),
        };
    }

    fn snapshotLsmNativeStorageStats(self: *const MainStoreOwner) ?lsm_backend.NativeStorageStats {
        return switch (self.*) {
            .mem, .native_catalog => null,
            .lsm => |handle| handle.backend.snapshotNativeStorageStats(),
        };
    }

    fn runLsmMaintenanceStep(self: *MainStoreOwner) !bool {
        return switch (self.*) {
            .mem, .native_catalog => false,
            .lsm => |*handle| try handle.backend.runMaintenanceStep(),
        };
    }

    fn runLsmMaintenanceStepBestEffort(self: *MainStoreOwner, due_only: bool) !bool {
        return switch (self.*) {
            .mem, .native_catalog => false,
            .lsm => |*handle| try handle.backend.runReadyMaintenanceStepBestEffort(due_only),
        };
    }

    fn commitStatsSnapshot(self: *MainStoreOwner) ?CommitStats {
        return switch (self.*) {
            .mem, .lsm, .native_catalog => null,
        };
    }
};

const OpenedMainStore = struct {
    store: backend_erased.NamespaceStore,
    owner: MainStoreOwner,
};

pub const PersistentIndex = struct {
    alloc: Allocator,
    // Each live generation owns its writer, WAL, and stores. Serialize its
    // mutations without fencing unrelated indexes or their IO runtimes.
    // Keep the wait address stable when the catalog moves a quiescent owner.
    storage_mu: *std.Io.Mutex,
    io: ?std.Io = null,
    writer: index_mod.IndexWriter,
    main_store: backend_erased.NamespaceStore,
    main_store_owner: MainStoreOwner,
    text_scopes: ?*TextScopes = null,
    segment_files: ?SegmentFileStore,
    /// Native catalog host directory or private staging for a protected owner.
    /// See `PersistentIndexOptions.scratch_dir` and `privateScratchDirectory`.
    scratch_dir: ?[]const u8 = null,
    scratch_requires_encryption: bool = false,
    retired_segment_file_deleter: ?*RetiredSegmentFileDeleter = null,
    retirement_reconcile_pending: bool = false,
    active_rebuild_page: ?*RebuildPage = null,
    wal: wal_mod.WAL,
    committed_lsn: u64,
    main_backend: MainBackend,
    wal_backend: wal_mod.StorageBackend,
    main_map_size: usize,
    wal_map_size: usize,
    read_only: bool = false,
    /// Every copy carries a version, and the doc map and dead set decide
    /// liveness (`text_storage_format_versions`). See
    /// docs/design/lite-performance/lite-full-text-storage.md.
    versioned: bool = false,
    /// A native catalog index from an older format: its owner resets and
    /// rebuilds it from the primary rows.
    needs_version_rebuild: bool = false,
    /// Inline publications prepared and not yet installed or aborted. Their
    /// commits may already be durable, so a refresh from the tip could load
    /// a level-0 record their install would then add again (or after
    /// another process merged it away): `refreshFromTip` refuses meanwhile.
    inline_in_flight: std.atomic.Value(u32) = .init(0),
    /// Level-0 publications prepared and not yet installed or aborted: a
    /// death arriving for one of their versions is parked until it lands.
    inline_segments_pending: std.atomic.Value(u32) = .init(0),
    /// Where each version of a loaded segment sits, for installing newly dead
    /// versions in memory (`installDeadVersions`).
    version_locations: VersionLocations = .{},
    /// Segment ids this process reserved at the tip and has not used yet
    /// (`reserveSegmentIdRange`); guarded by the writer mutex.
    reserved_segment_ids: struct { next: u64 = 0, end: u64 = 0 } = .{},

    /// A private candidate publishes all segments produced by one source page
    /// together with its cursor. Until commit they are unreachable orphan files
    /// (or owned buffers), so a crash cannot expose a partial or duplicate page.
    /// The candidate's single repair writer owns this synchronous scope.
    pub const RebuildPage = struct {
        index: *PersistentIndex,
        cursor: []const u8,
        segments: std.ArrayListUnmanaged(index_mod.ReplacementSegmentData) = .empty,
        active: bool = false,

        pub fn begin(self: *RebuildPage) !void {
            if (self.index.read_only) return error.ReadOnly;
            if (self.index.active_rebuild_page != null) return error.InvalidArgument;
            self.index.active_rebuild_page = self;
            self.active = true;
        }

        pub fn deinit(self: *RebuildPage) void {
            if (self.active) self.index.active_rebuild_page = null;
            for (self.segments.items) |*segment| {
                segment.data.deinit(self.index.alloc);
                self.index.deleteSegmentFile(segment.id);
            }
            self.segments.deinit(self.index.alloc);
            self.* = undefined;
        }

        pub fn commit(self: *RebuildPage) !void {
            std.debug.assert(self.active and self.index.active_rebuild_page == self);
            const index = self.index;
            index.lockStorage();
            defer index.unlockStorage();
            var txn = try index.beginWriteMainTxn();
            errdefer txn.abort();
            if (index.segment_files == null) for (self.segments.items) |*segment| {
                try txn.stageInlineSegment(index.alloc, segment.id, &segment.data);
            };
            var publication = if (self.segments.items.len != 0)
                try index.writer.prepareSegmentsManyData(&.{}, self.segments.items)
            else
                null;
            defer if (publication) |*prepared| prepared.abort();
            // A prepared publication already owns the writer mutex. A
            // cursor-only page must also sample the counter under that mutex
            // because an overlapping merge may reserve an output segment ID.
            const next_segment_id = if (publication != null) index.writer.next_segment_id else blk: {
                index.writer.lockMutex();
                defer index.writer.mu.unlock();
                break :blk index.writer.next_segment_id;
            };
            var resolution = VersionResolution.init(index);
            defer resolution.deinit();
            for (self.segments.items) |segment| {
                var range = try extractSegmentDataKeyRange(index.alloc, segment.data);
                defer range.deinit(index.alloc);
                if (index.resolvesAtTip()) try resolution.addSegment(segment.data.bytes(), null);
                try index.saveSegmentRange(&txn, segment.id, range);
                try index.updateActiveSegments(&txn, segment.id, .add);
            }
            var counter_floor: SegmentCounterFloor = .{ .floor = 0 };
            defer counter_floor.deinit();
            try index.saveSegmentCounterFloor(&txn, &counter_floor, next_segment_id);
            try txn.put(.meta, meta_rebuild_cursor, self.cursor);
            if (index.resolvesAtTip()) try resolution.stage(&txn);
            try txn.commit();
            if (publication) |*prepared| prepared.publish();
            resolution.install();
            self.segments.clearRetainingCapacity(); // ownership moved to writer
            index.active_rebuild_page = null;
            self.active = false;
            // The external repair intent may now advance independently. Its
            // cursor can lag this transaction, but cannot outrun durable pages.
            try index.main_store_owner.sync(true);
        }
    };

    pub fn rebuildCursorAlloc(self: *PersistentIndex, alloc: Allocator) !?[]u8 {
        self.lockStorage();
        defer self.unlockStorage();
        var txn = try self.beginReadMainTxn();
        defer txn.abort();
        const cursor = txn.get(.meta, meta_rebuild_cursor) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        return try alloc.dupe(u8, cursor);
    }

    pub const BackendStore = backend_adapter.Store(PersistentIndex, MainTxn, MainTxn, MainTxn, .{
        .capabilities = backendCapabilities,
        .begin_read = beginReadMainTxn,
        .begin_write = beginWriteMainTxn,
        .begin_batch = beginWriteMainTxn,
    });

    pub const SegmentSinkBuildFn = *const fn (*anyopaque, *segment_mod.SegmentSink) anyerror!void;

    pub fn privateScratchDirectory(self: *const PersistentIndex, fallback: []const u8) ?[]const u8 {
        if (self.scratch_requires_encryption) return null;
        if (self.segment_files) |store| return store.storage.privateScratchDirectory(fallback);
        if (self.main_backend == .native_catalog) return self.scratch_dir;
        return self.scratch_dir orelse fallback;
    }

    /// Postings and merge runs share the authenticated spool. Only this
    /// path may use a protected mount's nominated directory. An inline
    /// catalog has no host path of its own to fall back to.
    pub fn authenticatedScratchDirectory(self: *const PersistentIndex, fallback: []const u8) ?[]const u8 {
        if (self.scratch_requires_encryption) return self.scratch_dir;
        return self.privateScratchDirectory(fallback);
    }

    pub fn mergeScratch(self: *const PersistentIndex) ?segment_mod.MergeScratchOptions {
        const runtime = self.io orelse return null;
        const store = self.segment_files orelse return null;
        const directory = self.authenticatedScratchDirectory(store.root_dir) orelse return null;
        return .{
            .io = runtime,
            .directory = directory,
            .resource_manager = self.writer.resource_manager,
        };
    }

    pub fn supportsFileBackedSegmentArtifacts(self: *const PersistentIndex) bool {
        const store = self.segment_files orelse return false;
        return store.storage_owner != null or store.storage.vtable.open_leased_immutable_source != null or store.storage.vtable.map_immutable_artifact != null;
    }

    pub fn attachResourceManager(self: *PersistentIndex, manager: *resource_manager_mod.ResourceManager) void {
        self.writer.attachResourceManager(manager);
    }

    const MainTxn = struct {
        read: ?backend_erased.NamespaceReadTxn = null,
        write: ?backend_erased.NamespaceWriteTxn = null,
        retirement_cleanup_started: bool = false,

        const ReadAdapter = backend_adapter.NamespaceReadTxn(MainTxn, MainKeyspace, .{
            .abort = abort,
            .get = get,
        });
        const WriteAdapter = backend_adapter.NamespaceWriteTxn(MainTxn, MainKeyspace, .{
            .abort = abort,
            .commit = commit,
            .get = get,
            .put = put,
            .delete = delete,
        });

        fn open(store: *backend_erased.NamespaceStore, read_only: bool) !MainTxn {
            if (read_only) {
                return .{ .read = try store.beginRead() };
            }
            return .{ .write = try store.beginWrite() };
        }

        pub fn abort(self: *MainTxn) void {
            if (self.read) |*txn| {
                txn.abort();
                self.read = null;
            }
            if (self.write) |*txn| {
                txn.abort();
                self.write = null;
            }
        }

        pub fn commit(self: *MainTxn) !void {
            if (self.write) |*txn| {
                // `scopeDefault`, not `scope`: this is the generic/shared
                // fallback tag for every non-inline full-text/dense/sparse/
                // graph publication's own commit. A caller that already
                // pushed a more specific tag before reaching here (e.g.
                // `db.zig`'s `.text_merge_drain` around
                // `drainScheduledTextMerges`) must keep its own
                // attribution instead of having it shadowed by this push --
                // see `write_amplification_trace.zig`'s `scopeDefault` doc
                // comment and its own regression test.
                const wal_trace_scope = wal_trace.scopeDefault(.main_txn_commit);
                defer wal_trace_scope.end();
                try txn.commit();
                self.write = null;
                return;
            }
            return error.ReadOnly;
        }

        /// Marks this (still-open) write transaction as a background/
        /// ride-along publication ahead of `commit()`: safe only for work
        /// a caller can afford to redo after a crash (segment merge,
        /// retirement cleanup, async-consumer catch-up), never for a
        /// publication a caller is waiting on to be durably acknowledged.
        /// A no-op on backends with no such distinction (`.lsm`/`.mem`
        /// always commit durably); real on `.native_catalog` (see
        /// `native_catalog_backend.zig`'s `NamespaceTxn.setDurable`). This
        /// is the helper WS2's `Store.stageRideAlong` is meant to replace.
        pub fn setDurable(self: *MainTxn, durable: bool) void {
            if (self.write) |*txn| txn.setDurableHint(durable);
        }

        pub fn get(self: *MainTxn, keyspace: MainKeyspace, key: []const u8) ![]const u8 {
            const namespace = runtimeNamespace(keyspace);
            if (self.read) |*txn| return try txn.get(namespace, key);
            if (self.write) |*txn| return try txn.get(namespace, key);
            return error.TransactionClosed;
        }

        fn pinSegment(self: *MainTxn, key: []const u8) !?index_mod.SegmentData {
            const ns = runtimeNamespace(.segments);
            const pin = (if (self.read) |*txn|
                try txn.pinValue(ns, key)
            else if (self.write) |*txn|
                try txn.pinValue(ns, key)
            else
                return error.TransactionClosed) orelse return null;
            return .{ .owned_view = .{
                .bytes = pin.bytes,
                .owner = pin.owner,
                .release = pin.release,
                .file_backed = false,
            } };
        }

        // Stage the durable mutation before preparing the writer snapshot.
        // A native catalog pin keeps only this immutable record alive, even
        // after the transaction closes or a merge retires the segment.
        fn putInlineSegment(self: *MainTxn, id: u64, bytes: []const u8) !?index_mod.SegmentData {
            const key = std.mem.toBytes(std.mem.nativeToBig(u64, id));
            try self.put(.segments, &key, bytes);
            return self.pinSegment(&key);
        }

        fn adoptInlineSegment(self: *MainTxn, id: u64, bytes: *[]u8, transfer: *MergeTransfer) !?index_mod.SegmentData {
            const txn = if (self.write) |*write| write else return error.ReadOnly;
            const key = std.mem.toBytes(std.mem.nativeToBig(u64, id));
            const len = bytes.len;
            defer if (bytes.len == 0) {
                transfer.consumed += len;
            };
            if (!try txn.tryAdopt(runtimeNamespace(.segments), &key, transfer.backing, bytes)) return null;
            return try self.pinSegment(&key) orelse error.InvalidSegment;
        }

        fn stageInlineSegment(self: *MainTxn, alloc: Allocator, id: u64, data: *index_mod.SegmentData) !void {
            if (try self.putInlineSegment(id, data.bytes())) |pinned| {
                data.deinit(alloc);
                data.* = pinned;
            }
        }

        pub fn put(self: *MainTxn, keyspace: MainKeyspace, key: []const u8, value: []const u8) !void {
            if (self.write) |*txn| {
                try txn.put(runtimeNamespace(keyspace), key, value);
                return;
            }
            return error.ReadOnly;
        }

        pub fn delete(self: *MainTxn, keyspace: MainKeyspace, key: []const u8) !void {
            if (self.write) |*txn| {
                try txn.delete(runtimeNamespace(keyspace), key);
                return;
            }
            return error.ReadOnly;
        }

        /// Stages `resolver`, which the caller keeps alive until the commit
        /// returns. Native catalog backends only.
        fn stageResolver(self: *MainTxn, resolver: *native_catalog_backend.Resolver) !void {
            const bytes = native_catalog_backend.resolution(resolver);
            try self.put(.resolve, "resolver", &bytes);
        }

        pub fn openCursor(self: *MainTxn, keyspace: MainKeyspace) !backend_erased.Cursor {
            const namespace = runtimeNamespace(keyspace);
            if (self.read) |*txn| return try txn.openCursor(namespace);
            if (self.write) |*txn| return try txn.openCursor(namespace);
            return error.TransactionClosed;
        }

        fn readAdapter(self: *MainTxn) ReadAdapter {
            return ReadAdapter.init(self);
        }

        fn writeAdapter(self: *MainTxn) WriteAdapter {
            return WriteAdapter.init(self);
        }
    };

    fn beginReadMainTxn(self: *PersistentIndex) !MainTxn {
        return try MainTxn.open(&self.main_store, true);
    }

    fn beginWriteMainTxn(self: *PersistentIndex) !MainTxn {
        return try MainTxn.open(&self.main_store, false);
    }

    fn backendCapabilities(_: *PersistentIndex) backend_types.Capabilities {
        return .{
            .ordered_ranges = true,
            .reverse_ranges = true,
            .cursors = true,
            .native_namespaces = true,
            .write_batches = .atomic,
            .single_writer = true,
            .read_snapshots = .snapshot,
        };
    }

    pub fn backendStore(self: *PersistentIndex) BackendStore {
        return BackendStore.init(self);
    }

    /// Read generation-owned metadata from the same durable namespace as the
    /// active segment catalog. The returned bytes are owned by `alloc`.
    pub fn readGenerationMetadataAlloc(
        self: *PersistentIndex,
        alloc: Allocator,
        key: []const u8,
    ) !?[]u8 {
        self.lockStorage();
        defer self.unlockStorage();

        var txn = try self.beginReadMainTxn();
        defer txn.abort();
        const value = txn.get(.meta, key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        return try alloc.dupe(u8, value);
    }

    /// Persist generation-owned metadata before any segment whose semantics
    /// depend on it is admitted to the generation.
    pub fn writeGenerationMetadata(
        self: *PersistentIndex,
        key: []const u8,
        value: []const u8,
    ) !void {
        if (self.read_only) return error.ReadOnly;
        self.lockStorage();
        defer self.unlockStorage();

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        try txn.put(.meta, key, value);
        try txn.commit();
    }

    pub fn deleteGenerationMetadata(self: *PersistentIndex, key: []const u8) !void {
        if (self.read_only) return error.ReadOnly;
        self.lockStorage();
        defer self.unlockStorage();

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        txn.delete(.meta, key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        try txn.commit();
    }

    pub fn loadProjectionSeal(self: *PersistentIndex, alloc: Allocator) !?projection_seal.Seal {
        const raw = (try self.readGenerationMetadataAlloc(alloc, projection_seal.metadata_key)) orelse return null;
        defer alloc.free(raw);
        return try projection_seal.Seal.decode(raw);
    }

    /// Called only after ordered replay has applied every effect through the
    /// supplied cut. Force physical durability BEFORE publishing its coverage;
    /// a crash may leave data ahead of the seal, never a seal ahead of data.
    /// The owner must serialize this with its per-index replay/apply lane.
    pub fn publishProjectionSeal(self: *PersistentIndex, seal: projection_seal.Seal) !void {
        if (self.read_only) return error.ReadOnly;
        const wal_trace_scope = wal_trace.scope(.status_snapshot);
        defer wal_trace_scope.end();
        _ = try seal.encode();
        var next = seal;
        self.lockStorage();
        defer self.unlockStorage();
        var already_covered = false;
        {
            var read = try self.beginReadMainTxn();
            defer read.abort();
            const previous = read.get(.meta, projection_seal.metadata_key) catch |err| if (err == error.NotFound) null else return err;
            if (previous) |raw| {
                const old = try projection_seal.Seal.decode(raw);
                if (!old.sameIdentity(seal)) return error.ProjectionSealIdentityChanged;
                // Incremental replay preserves the completed baseline of this
                // physical generation. Reset/removal deletes the entire seal.
                if (next.baseline == null) next.baseline = old.baseline;
                next.applied_sequence = @max(next.applied_sequence, old.applied_sequence);
                already_covered = std.meta.eql(old, next);
            }
        }
        // Even an idempotent retry must finish a previously failed seal sync.
        try self.main_store_owner.sync(true);
        if (already_covered) return;
        try self.wal.sync(true);
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        try txn.put(.meta, projection_seal.metadata_key, &try next.encode());
        try txn.commit();
        try self.main_store_owner.sync(true);
    }

    /// WS4 phase 2: one merged, encoded seal record ready for an externally
    /// owned native transaction. `mutation()`'s returned `Mutation` borrows
    /// `self.encoded`; keep this value alive until that mutation has been
    /// handed to `commit_participant.View.putIndexCatalog`.
    pub const SealPublication = struct {
        encoded: projection_seal.Seal.Encoded,

        pub fn mutation(self: *const SealPublication) native_catalog_backend.Mutation {
            return .{ .namespace = "meta", .key = projection_seal.metadata_key, .value = &self.encoded };
        }
    };

    /// A Txn-free variant of `publishProjectionSeal`'s "read the previous
    /// seal, merge baseline/applied_sequence" step, for a `.native_catalog`
    /// index. Returns the merged, encoded seal as one more mutation for the
    /// caller to fold into an externally-owned native transaction, or
    /// `null` if the merge is identical to what is already durable
    /// (nothing to write -- mirrors `publishProjectionSeal`'s
    /// `already_covered` early return). Does not commit, sync, or install
    /// anything: `loadProjectionSeal` always reads through the main store,
    /// so once the returned mutation is durable there is nothing further
    /// to install, unlike `installInlineSegmentPublication`'s in-memory
    /// writer snapshot.
    ///
    /// Caller must serialize this with any other seal publication for the
    /// same index (the same per-index apply lane `publishProjectionSeal`'s
    /// own doc comment requires) -- this reads the previous seal without
    /// taking `lockStorage`, so a concurrent writer could otherwise race
    /// the merge.
    pub fn prepareInlineProjectionSealMutation(self: *PersistentIndex, seal: projection_seal.Seal) !?SealPublication {
        if (self.read_only) return error.ReadOnly;
        if (self.main_backend != .native_catalog) return error.NotNativeCatalogBackend;
        var next = seal;
        var read = try self.beginReadMainTxn();
        defer read.abort();
        const previous = read.get(.meta, projection_seal.metadata_key) catch |err| if (err == error.NotFound) null else return err;
        if (previous) |raw| {
            const old = try projection_seal.Seal.decode(raw);
            if (!old.sameIdentity(seal)) return error.ProjectionSealIdentityChanged;
            // Incremental replay preserves the completed baseline of this
            // physical generation. Reset/removal deletes the entire seal.
            if (next.baseline == null) next.baseline = old.baseline;
            next.applied_sequence = @max(next.applied_sequence, old.applied_sequence);
            if (std.meta.eql(old, next)) return null;
        }
        return .{ .encoded = try next.encode() };
    }

    /// Physical segments, including fully-deleted segments, are projection
    /// history. They prevent changing a generation's analyzer semantics.
    pub fn hasPhysicalSegments(self: *PersistentIndex) bool {
        const snap = self.writer.acquireSnapshot();
        defer snap.release();
        return snap.segments.len != 0;
    }

    fn openMainStore(alloc: Allocator, index_path: []const u8, opts: PersistentIndexOptions) !OpenedMainStore {
        switch (opts.main_backend) {
            .mem => {
                const backend = try alloc.create(mem_backend.Backend);
                errdefer alloc.destroy(backend);
                backend.* = mem_backend.Backend.init(alloc, .{});
                errdefer backend.close();

                var store = try backend.runtimeNamespaceStore(alloc);
                errdefer store.deinit();
                return .{
                    .store = store,
                    .owner = .{ .mem = backend },
                };
            },
            .lsm_memory => {
                var handle = try lsm_backend.BackendHandle.init(alloc, resolvedMainLsmOptions(opts, true));
                errdefer handle.close();

                var store = try handle.backend.runtimeNamespaceStore(alloc);
                errdefer store.deinit();
                return .{
                    .store = store,
                    .owner = .{ .lsm = handle },
                };
            },
            .lsm => {
                var handle = try lsm_backend.BackendHandle.open(alloc, index_path, resolvedMainLsmOptions(opts, false));
                errdefer handle.close();

                var store = try handle.backend.runtimeNamespaceStore(alloc);
                errdefer store.deinit();
                return .{
                    .store = store,
                    .owner = .{ .lsm = handle },
                };
            },
            .native_catalog => {
                const sink = opts.main_native_catalog_sink orelse return error.MissingNativeCatalogSink;
                const backend = try alloc.create(native_catalog_backend.Backend);
                errdefer alloc.destroy(backend);
                backend.* = try native_catalog_backend.Backend.init(alloc, .{
                    .sink = sink,
                    .scope = index_path,
                    .backend = .{ .read_only = opts.read_only },
                });
                errdefer backend.close();

                var store = try backend.runtimeNamespaceStore(alloc);
                errdefer store.deinit();
                return .{
                    .store = store,
                    .owner = .{ .native_catalog = backend },
                };
            },
        }
    }

    /// Deletes every record a `.native_catalog` main store keeps for the
    /// index at `path`: `open` scopes that store under `{path}/index`, and its
    /// WAL stays in memory.
    pub fn deleteNativeCatalogStorage(alloc: Allocator, sink: NativeCatalogSink, path: []const u8) !void {
        const scope = try std.fmt.allocPrint(alloc, "{s}/index", .{path});
        defer alloc.free(scope);
        try native_catalog_backend.deleteAllForScope(alloc, sink, scope);
    }

    /// Open or create a persistent index. Recovers existing state + replays WAL.
    pub fn open(alloc: Allocator, requested: PersistentIndexOptions) !PersistentIndex {
        var opts = requested;
        const scopes = if (opts.directory_text) |owner| blk: {
            // Directory text requires both a host segment store and an LSM
            // journal. The freestanding backend provides neither.
            if (builtin.os.tag == .freestanding or
                opts.main_backend != .lsm or opts.resolvedWalBackend() != .lsm or
                opts.main_lsm_storage != null or opts.wal_storage != null or
                opts.main_lsm_options.storage != null or opts.wal_lsm_options.storage != null or
                opts.main_lsm_options.wal_protection != null or opts.wal_lsm_options.wal_protection != null or
                opts.main_lsm_options.directory_key != null or opts.wal_lsm_options.directory_key != null)
                return error.InvalidProtectedSegmentConfiguration;
            const owned = try alloc.create(TextScopes);
            errdefer alloc.destroy(owned);
            owned.main = try protected_text.directoryMainScope(owner.parent, owner.index_name);
            errdefer owned.main.deinit();
            owned.wal = try lsm_backend.IndexLsmScope.text_wal.deriveEnrolled(owner.parent, owner.index_name);
            opts.main_lsm_options.wal_protection = &owned.main;
            opts.wal_lsm_options.wal_protection = &owned.wal;
            break :blk owned;
        } else null;
        errdefer if (scopes) |owned| owned.destroy(alloc);
        // The new owner is unpublished until recovery completes.
        const storage_mu = try alloc.create(std.Io.Mutex);
        errdefer alloc.destroy(storage_mu);
        storage_mu.* = .init;
        const path_span = std.mem.span(opts.path);
        const wal_storage = opts.wal_storage orelse opts.main_lsm_storage;
        const needs_host_dirs =
            (opts.main_backend == .lsm and opts.main_lsm_storage == null) or
            (opts.resolvedWalBackend() == .lsm and wal_storage == null);

        // Create subdirectories
        const index_path_raw = try std.fmt.allocPrint(alloc, "{s}/index", .{path_span});
        defer alloc.free(index_path_raw);
        const index_path = try alloc.dupeSentinel(u8, index_path_raw, 0);
        defer alloc.free(index_path);
        const index_path_span = index_path[0..index_path.len];
        if (builtin.os.tag != .freestanding and needs_host_dirs) {
            var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
            defer io_impl.deinit();
            try storage_io.createDirPathPortable(io_impl.io(), path_span);
            try storage_io.createDirPathPortable(io_impl.io(), index_path_span);
        }

        const wal_path_raw = try std.fmt.allocPrint(alloc, "{s}/wal", .{path_span});
        defer alloc.free(wal_path_raw);
        const wal_path = try alloc.dupeSentinel(u8, wal_path_raw, 0);
        defer alloc.free(wal_path);

        var segment_files: ?SegmentFileStore = null;
        // `.native_catalog` publishes small segments inline, as index-catalog
        // records in the same native transaction as their metadata (see
        // `indexSegmentOwned`'s `segment_files == null` branch and
        // `native_catalog_backend.zig`); it never needs a file-backed
        // SegmentFileStore or the artifact leases that come with one. Large
        // segments falling back to bounded unlinked staging is follow-up
        // work (see the design doc's WS4 §3.3 "Artifacts" note).
        if (opts.main_backend != .native_catalog and (builtin.os.tag != .freestanding or opts.main_lsm_storage != null)) {
            var segments_buf: [512]u8 = undefined;
            const segments_path = std.fmt.bufPrint(&segments_buf, "{s}/segments", .{path_span}) catch return error.PathTooLong;
            segment_files = try SegmentFileStore.open(
                alloc,
                segments_path,
                opts.main_lsm_storage,
                !opts.read_only,
                opts.main_lsm_options.io_runtime,
                opts.main_lsm_options.native_storage_pool,
            );
        }
        errdefer if (segment_files) |*store| store.close();

        if (scopes) |owned| {
            segment_files.?.protection = protected_text.directorySegmentProtection(&owned.main);
        }

        // Open WAL
        var restart_trace = @import("benchmark_device_io.zig").RestartTrace.begin();
        var wal = try wal_mod.WAL.open(wal_path.ptr, .{
            .map_size = opts.wal_map_size,
            .no_sync = opts.wal_no_sync,
            .commit_backend = walCommitBackendForOptions(opts.wal_commit_backend),
            .group_commit_window_ns = opts.wal_group_commit_window_ns,
            .group_commit_max_requests = opts.wal_group_commit_max_requests,
            .backend = opts.resolvedWalBackend(),
            .read_only = opts.read_only,
            .storage = wal_storage,
            .lsm_options = opts.wal_lsm_options,
            .clock = opts.wal_clock,
            .commit_scheduler = opts.wal_commit_scheduler,
            .model_commit_backend_completions = opts.model_wal_commit_backend_completions,
        });
        errdefer wal.close();

        // Open main backing store
        if (restart_trace) |*trace| trace.mark("text_wal_open");
        var opened_main = try openMainStore(alloc, index_path_span, opts);
        errdefer {
            opened_main.store.deinit();
            opened_main.owner.close(alloc);
        }

        // Open namespaces eagerly on writable backends
        if (!opts.read_only) {
            var setup_txn = try MainTxn.open(&opened_main.store, false);
            errdefer setup_txn.abort();
            try setup_txn.commit();
        }

        if (restart_trace) |*trace| trace.mark("text_main_open");
        var writer = try index_mod.IndexWriter.init(alloc);
        errdefer writer.deinit();
        var stale_active_ids = std.ArrayListUnmanaged(u64).empty;
        defer stale_active_ids.deinit(alloc);

        // Recovery: load existing segments from metadata plus immutable files.
        var committed_lsn: u64 = 0;
        var versioned = false;
        {
            var read_txn = try MainTxn.open(&opened_main.store, true);
            defer read_txn.abort();

            // Read committed_lsn
            const lsn_bytes = read_txn.get(.meta, meta_committed_lsn) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (lsn_bytes) |lb| {
                if (lb.len >= 8) committed_lsn = std.mem.readInt(u64, lb[0..8], .little);
            }

            if (restart_trace) |*trace| trace.mark("text_begin_read");
            const active_ids = try loadActiveSegmentIdsFromTxn(&read_txn, alloc);
            defer alloc.free(active_ids);
            if (opts.main_backend == .native_catalog) {
                const format = read_txn.get(.meta, meta_text_storage_format) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                versioned = if (format) |bytes| bytes.len == 4 and std.mem.readInt(u32, bytes[0..4], .little) == text_storage_format_versions else false;
            }
            var dead_versions: ?DeadVersions = if (versioned) try DeadVersions.load(alloc, &read_txn) else null;
            defer if (dead_versions) |*dead| dead.deinit();
            for (active_ids) |seg_id| {
                const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
                const seg_bytes = read_txn.get(.segments, &seg_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                const segment_data: index_mod.SegmentData = if (seg_bytes) |bytes| blk: {
                    if (segment_files) |*store| break :blk try store.publishExisting(seg_id, bytes);
                    break :blk try read_txn.pinSegment(&seg_key) orelse
                        index_mod.SegmentData.fromOwnedHeap(try alloc.dupe(u8, bytes));
                } else if (segment_files) |*store| blk: {
                    const segment_path = try store.pathAlloc(seg_id);
                    defer store.allocator.free(segment_path);
                    if (store.protection != null) break :blk try store.openPublishedSource(segment_path, seg_id);
                    if (comptime builtin.os.tag != .freestanding) {
                        if (store.storage_owner != null) {
                            break :blk index_mod.SegmentData.fromMapped(store.mapFile(segment_path) catch |err| switch (err) {
                                error.FileNotFound, error.EmptySegment => {
                                    try stale_active_ids.append(alloc, seg_id);
                                    continue;
                                },
                                else => return err,
                            });
                        }
                    }
                    if (store.storage.vtable.open_leased_immutable_source != null) {
                        const source = store.storage.openLeasedImmutableSource(alloc, segment_path) catch |err| switch (err) {
                            error.FileNotFound, error.EmptySegment => {
                                try stale_active_ids.append(alloc, seg_id);
                                continue;
                            },
                            else => return err,
                        };
                        break :blk index_mod.SegmentData.fromNative(source);
                    }
                    if (store.storage.vtable.map_fresh_immutable_artifact != null or store.storage.vtable.map_immutable_artifact != null) {
                        // The active ID has no content fingerprint to
                        // distinguish an old, valid inode from its replacement.
                        const artifact = (if (store.storage.vtable.map_fresh_immutable_artifact != null)
                            store.storage.mapFreshImmutableArtifact(alloc, segment_path, .preserve_cached)
                        else
                            store.storage.mapImmutableArtifact(alloc, segment_path)) catch |err| switch (err) {
                            error.FileNotFound, error.EmptySegment => {
                                try stale_active_ids.append(alloc, seg_id);
                                continue;
                            },
                            // Read-only filesystems still support the existing
                            // heap-backed reader when no private view is possible.
                            error.MappedArtifactUnavailable, error.MappedArtifactUnsupported => null,
                            else => return err,
                        };
                        if (artifact) |view| break :blk index_mod.SegmentData.fromMappedArtifact(view);
                    }
                    const loaded = store.storage.readFileAlloc(alloc, segment_path, std.math.maxInt(usize)) catch |err| switch (err) {
                        error.FileNotFound => {
                            try stale_active_ids.append(alloc, seg_id);
                            continue;
                        },
                        else => return err,
                    };
                    break :blk index_mod.SegmentData.fromOwnedHeap(loaded);
                } else {
                    try stale_active_ids.append(alloc, seg_id);
                    continue;
                };
                segment_data.madviseAccessPattern();
                writer.addSegmentWithIdData(seg_id, segment_data) catch |err| {
                    if (scopes == null and isStaleActiveSegmentDataError(err)) {
                        try stale_active_ids.append(alloc, seg_id);
                        continue;
                    }
                    return err;
                };

                if (dead_versions) |*dead| {
                    const segments = writer.snapshot().segments;
                    if (try derivedDeletionBitmap(alloc, segments[segments.len - 1].reader.encoded(), dead)) |bitmap| writer.setDeletionBitmap(seg_id, bitmap);
                    continue;
                }
                const deletion_bytes = read_txn.get(.deletions, &seg_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (deletion_bytes) |bytes| {
                    const segments = writer.snapshot().segments;
                    const doc_count = segments[segments.len - 1].reader.doc_count;
                    var bitmap = try roaring.RoaringBitmap.fromPersistedDeletionBytes(alloc, bytes, doc_count);
                    if (!bitmap.isEmpty()) {
                        writer.setDeletionBitmap(seg_id, bitmap);
                    } else {
                        bitmap.deinit();
                    }
                }
            }

            // Level-0 segments: one record each, live until a merge folds it.
            if (dead_versions) |*dead| {
                var cursor = read_txn.openCursor(.l0) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (cursor) |*c| {
                    defer c.close();
                    var entry = try c.first();
                    while (entry) |item| : (entry = try c.next()) {
                        if (item.key.len != 8) return error.InvalidLevel0Segment;
                        const seg_id = l0SegmentId(std.mem.readInt(u64, item.key[0..8], .big));
                        try writer.addSegmentWithIdData(seg_id, index_mod.SegmentData.fromOwnedHeap(try alloc.dupe(u8, item.value)));
                        const segments = writer.snapshot().segments;
                        if (try derivedDeletionBitmap(alloc, segments[segments.len - 1].reader.encoded(), dead)) |bitmap| writer.setDeletionBitmap(seg_id, bitmap);
                    }
                }
            }

            const next_seg_id_bytes = read_txn.get(.meta, meta_next_seg_id) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (next_seg_id_bytes) |bytes| {
                if (bytes.len >= @sizeOf(u64)) {
                    writer.next_segment_id = @max(
                        writer.next_segment_id,
                        std.mem.readInt(u64, bytes[0..@sizeOf(u64)], .little),
                    );
                }
            }
        }

        if (restart_trace) |*trace| trace.mark("text_segments");
        // Replay WAL entries after committed_lsn
        const wal_entries = try wal.iterateFrom(alloc, committed_lsn + 1);
        defer {
            for (wal_entries) |e| alloc.free(@constCast(e.data));
            alloc.free(wal_entries);
        }

        const protected_scratch = opts.requiresProtectedScratch();
        var pi = PersistentIndex{
            .storage_mu = storage_mu,
            .io = opts.io,
            .alloc = alloc,
            .writer = writer,
            .main_store = opened_main.store,
            .main_store_owner = opened_main.owner,
            .segment_files = segment_files,
            .text_scopes = scopes,
            .scratch_dir = if (segment_files) |store|
                if (protected_scratch) store.storage.privateScratchDirectory(store.root_dir) else null
            else
                opts.scratch_dir,
            .scratch_requires_encryption = protected_scratch,
            .wal = wal,
            .committed_lsn = committed_lsn,
            .main_backend = opts.main_backend,
            .wal_backend = opts.resolvedWalBackend(),
            .main_map_size = opts.main_map_size,
            .wal_map_size = opts.wal_map_size,
            .read_only = opts.read_only,
            .versioned = versioned,
        };

        // Replay each WAL entry
        if (!opts.read_only) {
            for (wal_entries) |entry| {
                try pi.replayWalEntry(entry.lsn, entry.data);
            }
        }

        if (!opts.read_only and stale_active_ids.items.len > 0) {
            std.log.warn("persistent index pruning {d} stale active segment references path={s}", .{
                stale_active_ids.items.len,
                path_span,
            });
            try pi.pruneMissingActiveSegmentsLocked(stale_active_ids.items);
        }
        if (!opts.read_only) {
            try pi.pruneActiveSegmentsMissingRangesOrDataLocked(path_span);
        }
        if (pi.keepsDocMap()) try pi.ensureVersionedFormatLocked();

        if (pi.segment_files) |*store| {
            // The catalog, active segments and WAL have all recovered. The
            // native writer lock excludes a concurrent publication here.
            if (!opts.read_only and pi.main_store_owner == .lsm and pi.main_store_owner.lsm.backend.root_writer_lock != null)
                try store.discardInterruptedPublications(persistentStorageIo(opts.io));
            pi.retired_segment_file_deleter = try RetiredSegmentFileDeleter.init(alloc, store);
            pi.writer.setRetiredSegmentCleanup(pi.retired_segment_file_deleter.?.cleanup());
            if (!opts.read_only) pi.reconcileRetiredSegmentFilesLocked();
        }

        if (restart_trace) |*trace| trace.mark("text_replay");
        return pi;
    }

    fn lockStorage(self: *PersistentIndex) void {
        self.storage_mu.lockUncancelable(persistentStorageIo(self.io));
    }

    fn unlockStorage(self: *PersistentIndex) void {
        self.storage_mu.unlock(persistentStorageIo(self.io));
    }

    pub fn close(self: *PersistentIndex) void {
        self.lockStorage();
        self.version_locations.deinit(self.alloc);
        self.writer.deinit();
        if (self.retired_segment_file_deleter) |deleter| deleter.closeQueue();
        self.flushCompletedRetirementMarkersLocked();
        if (self.retired_segment_file_deleter) |deleter| {
            if (deleter.native_storage_lease == null) deleter.disarm();
        }
        self.wal.close();
        self.main_store.deinit();
        self.main_store_owner.close(self.alloc);
        if (self.retired_segment_file_deleter) |deleter| deleter.release();
        if (self.segment_files) |*store| store.close();
        if (self.text_scopes) |owned| owned.destroy(self.alloc);
        self.unlockStorage();
        self.alloc.destroy(self.storage_mu);
        self.* = undefined;
    }

    /// Tears down a pre-crash owner without allowing it to flush, compact, or
    /// reclaim files after storage has been rolled back to a durable snapshot.
    pub fn abandonAfterCrash(self: *PersistentIndex) void {
        self.lockStorage();
        if (self.retired_segment_file_deleter) |deleter| {
            // Disarming here is too late to order against the storage rollback.
            // Keep the call defensive in optimized builds, but make misuse fail
            // loudly in Debug so every modeled-crash owner establishes the fence.
            std.debug.assert(deleter.isDisarmed());
            deleter.disarm();
        }
        self.version_locations.deinit(self.alloc);
        self.writer.deinit();
        self.wal.abandonAfterCrash();
        self.main_store.deinit();
        self.main_store_owner.abandonAfterCrash(self.alloc);
        if (self.retired_segment_file_deleter) |deleter| deleter.release();
        if (self.segment_files) |*store| store.close();
        if (self.text_scopes) |owned| owned.destroy(self.alloc);
        self.unlockStorage();
        self.alloc.destroy(self.storage_mu);
        self.* = undefined;
    }

    /// Fence delayed cleanup before a modeled device rolls its namespace back.
    /// On return, no retired-segment callback is executing and future callbacks
    /// owned by this generation are inert. Callers must invoke this before the
    /// rollback, then use abandonAfterCrash() to tear down the stale generation.
    pub fn prepareForCrashRollback(self: *PersistentIndex) void {
        self.lockStorage();
        defer self.unlockStorage();
        if (self.retired_segment_file_deleter) |deleter| deleter.disarm();
    }

    fn clearCompletedRetirementMarkersInTxn(self: *PersistentIndex, txn: *MainTxn) !void {
        if (txn.retirement_cleanup_started) return;
        txn.retirement_cleanup_started = true;
        const deleter = self.retired_segment_file_deleter orelse return;
        const store = &(self.segment_files orelse return);

        // Retry work discovered by an earlier transaction once per subsequent
        // publication boundary. Newly discovered failures wait for the next
        // boundary, avoiding a tight retry loop on a persistent I/O failure.
        // A maintenance worker may be unlinking without the publication
        // lock. Never join it while committing a new foreground segment.
        if (!deleter.drain_mu.tryLock()) return;
        defer deleter.drain_mu.unlock();
        deleter.retryFailedDeletes();
        _ = deleter.drainReady(RetiredSegmentFileDeleter.ready_per_boundary);
        if (self.retirement_reconcile_pending) {
            if (self.discoverRetiredSegmentFilesInTxn(txn)) {
                self.retirement_reconcile_pending = false;
            } else |err| {
                // Reconciliation is maintenance, not a publication
                // prerequisite. Preserve the pending bit and let the write
                // proceed; a later transaction retries the scan.
                if (builtin.os.tag != .freestanding) {
                    std.log.warn("retired text segment reconciliation deferred: {s}", .{@errorName(err)});
                }
            }
        }
        const completed_ids = deleter.snapshotCompletedIds(self.alloc, RetiredSegmentFileDeleter.completed_markers_per_boundary) catch return;
        defer self.alloc.free(completed_ids);
        if (completed_ids.len == 0) return;

        const pending_ids = self.alloc.alloc(u64, completed_ids.len) catch return;
        defer self.alloc.free(pending_ids);
        var pending_count: usize = 0;
        for (completed_ids) |seg_id| {
            const retired_key = retiredSegmentMetaKey(seg_id);
            if (txn.get(.meta, &retired_key)) |_| {
                pending_ids[pending_count] = seg_id;
                pending_count += 1;
            } else |err| switch (err) {
                error.NotFound => deleter.acknowledgeCompletedId(seg_id),
                else => return err,
            }
        }
        if (pending_count == 0) return;

        store.syncDeletes() catch |err| {
            if (builtin.os.tag != .freestanding) {
                std.log.warn("retired text segment directory sync deferred: {s}", .{@errorName(err)});
            }
            return;
        };
        for (pending_ids[0..pending_count]) |seg_id| {
            const retired_key = retiredSegmentMetaKey(seg_id);
            txn.delete(.meta, &retired_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
    }

    fn flushCompletedRetirementMarkersLocked(self: *PersistentIndex) void {
        if (self.read_only) return;
        const deleter = self.retired_segment_file_deleter orelse return;
        if (!self.retirement_reconcile_pending and !deleter.hasRetirementWork()) return;
        var txn = self.beginWriteMainTxn() catch |err| {
            if (builtin.os.tag != .freestanding) {
                std.log.warn("retired text segment marker flush deferred: {s}", .{@errorName(err)});
            }
            return;
        };
        var txn_open = true;
        defer if (txn_open) txn.abort();
        self.clearCompletedRetirementMarkersInTxn(&txn) catch |err| {
            if (builtin.os.tag != .freestanding) {
                std.log.warn("retired text segment marker flush deferred: {s}", .{@errorName(err)});
            }
            return;
        };
        txn.commit() catch |err| {
            if (builtin.os.tag != .freestanding) {
                std.log.warn("retired text segment marker flush commit deferred: {s}", .{@errorName(err)});
            }
            return;
        };
        txn_open = false;
    }

    /// Discover durable retirement work on open. Failed scans stay pending;
    /// failed unlinks are retained by the live owner and retried at the next
    /// segment publication boundary (or close), without rescanning the catalog.
    fn reconcileRetiredSegmentFilesLocked(self: *PersistentIndex) void {
        if (self.read_only) return;
        if (self.segment_files == null or self.retired_segment_file_deleter == null) return;
        self.retirement_reconcile_pending = true;
        self.flushCompletedRetirementMarkersLocked();
    }

    fn discoverRetiredSegmentFilesInTxn(self: *PersistentIndex, txn: *MainTxn) !void {
        const deleter = self.retired_segment_file_deleter orelse return;
        const retired_ids = try loadRetiredSegmentIdsFromTxn(txn, self.alloc);
        defer self.alloc.free(retired_ids);
        for (retired_ids) |seg_id| {
            const active_key = activeSegmentMetaKey(seg_id);
            const is_active = if (txn.get(.meta, &active_key)) |_| true else |err| switch (err) {
                error.NotFound => false,
                else => return err,
            };
            if (is_active) {
                try deleter.completeWithoutDelete(seg_id);
            } else {
                try deleter.deleteOrQueue(seg_id);
            }
        }
    }

    pub fn resetAllForRebuild(self: *PersistentIndex) !void {
        if (self.read_only) return error.ReadOnly;

        const retired_cleanup = self.writer.retired_segment_cleanup;
        const resource_manager = self.writer.resource_manager;
        var replacement_writer = try index_mod.IndexWriter.init(self.alloc);
        var replacement_writer_moved = false;
        defer if (!replacement_writer_moved) replacement_writer.deinit();
        replacement_writer.setRetiredSegmentCleanup(retired_cleanup);
        if (resource_manager) |manager| replacement_writer.attachResourceManager(manager);

        self.lockStorage();
        defer self.unlockStorage();

        // Segment filenames are keyed by ID. Preserve the high-water mark so
        // cleanup retained by an older snapshot can never target a newly
        // rebuilt segment, including after closing and reopening an empty
        // rebuilt index.
        replacement_writer.next_segment_id = self.writer.next_segment_id;

        const active_ids = blk: {
            var read_txn = try self.beginReadMainTxn();
            defer read_txn.abort();
            break :blk try self.loadActiveSegmentIds(&read_txn, self.alloc);
        };
        defer self.alloc.free(active_ids);

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        for (active_ids) |seg_id| {
            const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
            txn.delete(.segments, &seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, seg_id);
            try self.updateActiveSegments(&txn, seg_id, .remove);
        }
        var counter_floor: SegmentCounterFloor = .{ .floor = 0 };
        defer counter_floor.deinit();
        try self.saveSegmentCounterFloor(&txn, &counter_floor, replacement_writer.next_segment_id);
        txn.delete(.meta, meta_rebuild_cursor) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        txn.delete(.meta, meta_repair_merge_width) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        txn.delete(.meta, projection_seal.metadata_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
        // A rebuild starts the version history over: no earlier current or
        // dead version may outrank or hide the rebuild's own copies.
        var tip_entries: []native_catalog_backend.Entry = &.{};
        defer if (tip_entries.len != 0) native_catalog_backend.Backend.freeEntries(self.alloc, tip_entries);
        if (self.keepsDocMap()) {
            switch (self.main_store_owner) {
                .native_catalog => |backend| tip_entries = try backend.loadTipEntriesAlloc(self.alloc),
                else => {},
            }
            for (tip_entries) |entry| try txn.delete(.docmap, entry.key);
            try deleteAllInKeyspace(self.alloc, &txn, .l0);
            try deleteAllInKeyspace(self.alloc, &txn, .dead);
            txn.delete(.meta, meta_rebuild_versions) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            var format: [4]u8 = undefined;
            std.mem.writeInt(u32, &format, text_storage_format_versions, .little);
            try txn.put(.meta, meta_text_storage_format, &format);
        }
        // Reset must retire physical owners just like a merge. A statement
        // can outlive this writer and still require its original segments.
        var retiring = if (retired_cleanup != null and active_ids.len != 0)
            try self.writer.prepareSegmentsManyData(active_ids, &.{})
        else
            null;
        errdefer if (retiring) |*prepared| prepared.abort();
        try txn.commit();
        if (retiring) |*prepared| prepared.publish();
        if (self.keepsDocMap()) {
            self.versioned = true;
            self.needs_version_rebuild = false;
        }
        self.version_locations.clear(self.alloc);

        // The catalog transaction is the logical reset commit. Retaining the
        // committed WAL watermark makes every pre-reset record ineligible for
        // replay, even if the process crashes immediately after this point.
        // Normal post-reset indexing advances and truncates the WAL later.
        self.writer.deinit();
        self.writer = replacement_writer;
        replacement_writer_moved = true;
    }

    /// Apply the changed records from a peer publication, including the
    /// segment additions and retirements made by a merge.
    pub fn refreshChangedFromTip(self: *PersistentIndex, changed: []const native_catalog_backend.Mutation) !void {
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const alloc = arena.allocator();
        const delta = try alloc.dupe(native_catalog_backend.Mutation, changed);
        const values = try alloc.alloc(?[]const u8, delta.len);
        try backend.loadCommittedValues(alloc, delta, values);
        for (delta, values) |*key, value| {
            key.is_delete = value == null;
            key.value = value orelse "";
        }
        return self.refreshPeerDelta(delta) catch |err| switch (err) {
            error.UnsupportedRefresh => self.refreshFromTip(),
            else => err,
        };
    }

    /// Refused while inline writes of this process are between commit and
    /// install: a peer may have retired or merged what they will publish.
    pub fn refreshPeerDelta(self: *PersistentIndex, changed: []const native_catalog_backend.Mutation) !void {
        defer self.settleVersionLocations();
        // Built outside `lockStorage`; a publication landing meanwhile (a
        // merge) makes it stale, and it is built again.
        for (0..4) |_| {
            var prepared = (try self.preparePeerDelta(changed)) orelse return;
            defer prepared.deinit(self.alloc);
            if (try self.installPeerDelta(&prepared)) return;
        }
        return error.UnsupportedRefresh;
    }

    /// Finishes queued version routing, one bounded step per routing-lock
    /// hold. Run without this index's apply guard.
    pub fn settleVersionLocations(self: *PersistentIndex) void {
        self.version_locations.settle(self.alloc);
    }

    /// A peer delta read and built without this index's locks: the
    /// replacement snapshot against a pinned writer snapshot, the new
    /// segments with their deletions, each kept segment's deletions with
    /// its newly dead versions added, and the mirror with the delta
    /// applied. `installPeerDelta` validates and publishes them together.
    pub const PreparedPeerDelta = struct {
        arena: std.heap.ArenaAllocator,
        keys: []native_catalog_backend.Mutation,
        /// The writer snapshot it was built against, retained.
        base: *index_mod.IndexSnapshot,
        /// The mirror's epoch before anything was read from it.
        mirror_epoch: u64,
        removed: []u64 = &.{},
        additions: std.ArrayListUnmanaged(index_mod.ReplacementSegmentData) = .empty,
        replacement: ?index_mod.IndexWriter.PreparedSegmentReplacement = null,
        /// Kept segments' full deletion bitmaps, at their positions in the
        /// published snapshot, with the deletion count each was built from.
        kept: std.ArrayListUnmanaged(index_mod.KeptDeletion) = .empty,
        deletion_counts: std.ArrayListUnmanaged(u32) = .empty,
        mirror: ?native_catalog_backend.Backend.PreparedMirror = null,
        /// Version columns decoded here, private until installed into the
        /// shared lookup (`version_locations`) with the snapshot they
        /// belong to.
        columns: std.ArrayListUnmanaged(DecodedColumn) = .empty,

        pub const DecodedColumn = struct { seg_id: u64, index: ?*VersionLocations.SegmentVersions };

        pub fn deinit(self: *PreparedPeerDelta, alloc: Allocator) void {
            if (self.replacement) |*prepared| prepared.abort();
            for (self.additions.items) |*entry| {
                if (entry.prepared_reader) |*reader| reader.deinit();
                if (entry.deleted_owned) |*bitmap| bitmap.deinit();
                entry.data.deinit(alloc);
            }
            self.additions.deinit(alloc);
            for (self.kept.items) |*item| item.deinit();
            self.kept.deinit(alloc);
            self.deletion_counts.deinit(alloc);
            if (self.mirror) |*mirror| mirror.deinit();
            for (self.columns.items) |column| if (column.index) |index| index.destroy(alloc);
            self.columns.deinit(alloc);
            self.base.release();
            self.arena.deinit();
            self.* = undefined;
        }
    };

    /// Null when the delta changes nothing this index serves.
    pub fn preparePeerDelta(self: *PersistentIndex, changed: []const native_catalog_backend.Mutation) !?PreparedPeerDelta {
        if (!self.versioned or self.inline_in_flight.load(.acquire) != 0 or
            self.inline_segments_pending.load(.acquire) != 0) return error.UnsupportedRefresh;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        var keys = std.ArrayListUnmanaged(native_catalog_backend.Mutation).empty;
        defer keys.deinit(self.alloc);
        for (changed) |key| {
            const namespace = key.namespace orelse return error.UnsupportedRefresh;
            if (std.mem.eql(u8, namespace, native_catalog_backend.tip_namespace)) continue;
            if (!std.mem.eql(u8, namespace, dead_namespace) and
                !std.mem.eql(u8, namespace, l0_namespace) and
                !std.mem.eql(u8, namespace, runtimeNamespace(.deletions).name.?) and
                !std.mem.eql(u8, namespace, runtimeNamespace(.segments).name.?) and
                !std.mem.eql(u8, namespace, runtimeNamespace(.meta).name.?))
                return error.UnsupportedRefresh;
            if (std.mem.eql(u8, namespace, runtimeNamespace(.meta).name.?) and std.mem.eql(u8, key.key, meta_text_storage_format)) {
                if (key.is_delete or key.value.len != 4 or std.mem.readInt(u32, key.value[0..4], .little) != text_storage_format_versions)
                    return error.UnsupportedRefresh;
            }
            // Versioned segments derive liveness from the dead set. Merge
            // and reset still emit tombstones for legacy deletion bitmaps.
            if (!key.is_delete and std.mem.eql(u8, namespace, runtimeNamespace(.deletions).name.?))
                return error.UnsupportedRefresh;
            try keys.append(self.alloc, key);
        }
        if (keys.items.len == 0) return null;

        const mirror_epoch = backend.state_epoch.load(.acquire);
        var prepared: PreparedPeerDelta = .{
            .arena = std.heap.ArenaAllocator.init(self.alloc),
            .keys = &.{},
            .base = self.writer.acquireSnapshot(),
            .mirror_epoch = mirror_epoch,
        };
        errdefer prepared.deinit(self.alloc);
        const alloc = prepared.arena.allocator();
        prepared.keys = try alloc.dupe(native_catalog_backend.Mutation, keys.items);
        const base = prepared.base;

        var read = try self.beginReadMainTxn();
        defer read.abort();
        var changed_dead = std.AutoHashMapUnmanaged(u32, ?[]const u8).empty;
        var dead_tip: DeadVersions = .{ .alloc = alloc };
        defer dead_tip.deinit();
        var newly_dead = std.ArrayListUnmanaged(u64).empty;
        for (prepared.keys) |key| {
            if (!std.mem.eql(u8, key.namespace.?, dead_namespace)) continue;
            if (key.key.len != 4) return error.InvalidDeadVersions;
            const bucket = std.mem.readInt(u32, key.key[0..4], .big);
            try changed_dead.put(alloc, bucket, if (key.is_delete) null else key.value);
            if (key.is_delete) continue;
            const high = @as(u64, bucket) << 32;
            const previous = read.get(.dead, key.key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            var before = if (previous) |bytes| try roaring.RoaringBitmap.fromBytes(alloc, bytes) else roaring.RoaringBitmap.init(alloc);
            defer before.deinit();
            var after = try roaring.RoaringBitmap.fromBytes(alloc, key.value);
            defer after.deinit();
            after.andNotWith(&before);
            var it = after.iterator();
            while (it.next()) |low| try newly_dead.append(alloc, high | low);
        }

        var regular_segment_bytes = std.AutoHashMapUnmanaged(u64, []const u8).empty;
        for (prepared.keys) |key| {
            if (key.is_delete or !std.mem.eql(u8, key.namespace.?, runtimeNamespace(.segments).name.?)) continue;
            if (key.key.len != 8) return error.InvalidSegmentCounter;
            const id = std.mem.readInt(u64, key.key[0..8], .big);
            try regular_segment_bytes.put(alloc, id, key.value);
        }
        var removed = std.ArrayListUnmanaged(u64).empty;
        for (prepared.keys) |key| {
            const namespace = key.namespace.?;
            const segment_id = if (std.mem.eql(u8, namespace, l0_namespace)) id: {
                if (key.key.len != 8) return error.InvalidLevel0Segment;
                break :id l0SegmentId(std.mem.readInt(u64, key.key[0..8], .big));
            } else if (std.mem.eql(u8, namespace, runtimeNamespace(.meta).name.?) and std.mem.startsWith(u8, key.key, meta_active_segment_prefix)) id: {
                const encoded = key.key[meta_active_segment_prefix.len..];
                if (encoded.len != 8) return error.InvalidSegmentCounter;
                break :id std.mem.readInt(u64, encoded[0..8], .big);
            } else continue;
            const exists = (try base.segmentIndex(segment_id)) != null;
            if (key.is_delete) {
                if (exists) try removed.append(alloc, segment_id);
                continue;
            }
            if (exists) continue;
            const bytes = if (isL0SegmentId(segment_id)) key.value else regular_segment_bytes.get(segment_id) orelse return error.UnsupportedRefresh;
            try prepared.additions.ensureUnusedCapacity(self.alloc, 1);
            var data = index_mod.SegmentData.fromOwnedHeap(try self.alloc.dupe(u8, bytes));
            errdefer data.deinit(self.alloc);
            var reader = try data.initReader(self.writer.alloc);
            errdefer reader.deinit();
            const versions = try reader.docVersionsAlloc(alloc);
            const bitmap = try self.peerDeletionBitmap(&read, &dead_tip, &changed_dead, reader.doc_count, versions);
            prepared.additions.appendAssumeCapacity(.{ .id = segment_id, .data = data, .prepared_reader = reader, .deleted_owned = bitmap });
        }
        prepared.removed = removed.items;
        if (newly_dead.items.len != 0) {
            try self.prepareKeptDeletions(&prepared, newly_dead.items);
        }
        if (removed.items.len != 0 or prepared.additions.items.len != 0 or prepared.kept.items.len != 0)
            prepared.replacement = try self.writer.prepareSegmentsAgainst(base, self.alloc, prepared.removed, prepared.additions.items, prepared.kept.items);
        prepared.mirror = try backend.prepareExternalMirror(prepared.keys);
        return prepared;
    }

    /// Each kept segment's deletions with `versions` that live in it added,
    /// positioned for the snapshot the delta publishes. Versions are found
    /// through the shared lookup where it is current and otherwise in
    /// columns decoded here, which stay private to the delta until it
    /// installs: a stale preparation leaves the lookup as it was.
    fn prepareKeptDeletions(self: *PersistentIndex, prepared: *PreparedPeerDelta, versions: []const u64) !void {
        const alloc = prepared.arena.allocator();
        const base = prepared.base;
        var removed = std.AutoHashMapUnmanaged(u64, void).empty;
        for (prepared.removed) |id| try removed.put(alloc, id, {});
        const locations = &self.version_locations;
        var by_segment = std.AutoArrayHashMapUnmanaged(u64, std.ArrayListUnmanaged(u32)).empty;
        var missing = std.AutoHashMapUnmanaged(u64, void).empty;
        var unindexed = std.ArrayListUnmanaged(u64).empty;
        {
            @import("antfly_platform").sync.lockYielding(&locations.mutex);
            defer locations.mutex.unlock();
            locations.advanceLocked(self.alloc);
            for (versions) |version| {
                if (try locations.lookupLocked(base, version, &removed)) |location| {
                    const slot = try by_segment.getOrPut(alloc, location.seg_id);
                    if (!slot.found_existing) slot.value_ptr.* = .empty;
                    try slot.value_ptr.append(alloc, location.local_id);
                    continue;
                }
                try missing.put(alloc, version, {});
            }
            if (missing.count() != 0) for (base.segments) |*segment| {
                if (locations.segments.contains(segment.id) or removed.contains(segment.id)) continue;
                try unindexed.append(alloc, segment.id);
            };
        }
        // Built here, outside every lock; attached only once the delta
        // publishes (`installVersionColumns`).
        for (unindexed.items) |seg_id| {
            const position = (try base.segmentIndex(seg_id)).?;
            try prepared.columns.ensureUnusedCapacity(self.alloc, 1);
            const index = try VersionLocations.SegmentVersions.build(self.alloc, &base.segments[position], true);
            prepared.columns.appendAssumeCapacity(.{ .seg_id = seg_id, .index = index });
            // This column was just decoded. Joining its rows against the
            // missing set visits each decoded row once across all segments.
            for (index.column, 0..) |version, local| {
                if (version == 0 or !missing.contains(version)) continue;
                const slot = try by_segment.getOrPut(alloc, seg_id);
                if (!slot.found_existing) slot.value_ptr.* = .empty;
                try slot.value_ptr.append(alloc, @intCast(local));
            }
        }
        for (base.segments) |*segment| {
            if (removed.contains(segment.id)) continue;
            const locals = by_segment.get(segment.id) orelse continue;
            try prepared.kept.ensureUnusedCapacity(self.alloc, 1);
            try prepared.deletion_counts.ensureUnusedCapacity(self.alloc, 1);
            const state = try segment.cloneDeletedState(self.writer.alloc);
            var bitmap = state.bitmap orelse roaring.RoaringBitmap.init(self.writer.alloc);
            errdefer bitmap.deinit();
            for (locals.items) |local| try bitmap.add(local);
            prepared.kept.appendAssumeCapacity(.{ .id = segment.id, .bitmap = bitmap });
            prepared.deletion_counts.appendAssumeCapacity(state.count);
        }
    }

    /// Publishes a prepared delta if nothing reached the index since it was
    /// prepared; false when stale. The caller holds this index's apply
    /// guard, which its writers and inline stagings take. Only validation,
    /// and swaps run here: kept segments' new tombstones are part of the
    /// published snapshot, so no reader sees the new copies without them.
    ///
    /// Routing work it queues (a table grow, rerouting) is left for
    /// `settleVersionLocations`, which the caller runs after releasing the
    /// apply guard: lookups use the old table and pending segments until
    /// then, and the work can be proportional to every routed version.
    pub fn installPeerDelta(self: *PersistentIndex, prepared: *PreparedPeerDelta) !bool {
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        self.lockStorage();
        defer self.unlockStorage();
        // An inline write staged since preparation may still be waiting to
        // install, and depends on the decision stamps this would clear.
        if (self.inline_in_flight.load(.acquire) != 0 or self.inline_segments_pending.load(.acquire) != 0) return error.UnsupportedRefresh;
        if (backend.state_epoch.load(.acquire) != prepared.mirror_epoch) return false;
        if (@atomicLoad(*index_mod.IndexSnapshot, &self.writer.current, .acquire) != prepared.base) return false;
        for (prepared.kept.items, prepared.deletion_counts.items) |item, count| {
            const index = (try prepared.base.segmentIndex(item.id)) orelse return false;
            if (prepared.base.segments[index].shared.deleted_count.load(.acquire) != count) return false;
        }
        if (prepared.replacement) |*replacement| {
            const published = replacement.publishIfCurrent();
            prepared.replacement = null;
            if (!published) return false;
            // Published: the writer owns the data, readers and deletions.
            prepared.additions.clearRetainingCapacity();
        }
        if (prepared.mirror) |*mirror| {
            // The epoch was checked above under the same guard.
            if (!mirror.publishIfEpoch(prepared.mirror_epoch)) backend.invalidateMirror();
        }
        backend.forgetDecisions();
        self.installVersionColumns(prepared);
        for (prepared.keys) |key| {
            if (key.is_delete or !std.mem.eql(u8, key.namespace.?, runtimeNamespace(.meta).name.?) or !std.mem.eql(u8, key.key, meta_next_seg_id)) continue;
            self.writer.next_segment_id = @max(self.writer.next_segment_id, try decodeNextSegmentId(key.value));
        }
        return true;
    }

    /// After a delta published: the lookup detaches the segments the delta
    /// retired, by id from its own list, and attaches the indexes it built
    /// for segments still served. Each is O(1); their versions are routed
    /// in and out in bounded steps (`VersionLocations.advanceLocked`),
    /// which `installPeerDelta` settles once it holds no lock.
    fn installVersionColumns(self: *PersistentIndex, prepared: *PreparedPeerDelta) void {
        const locations = &self.version_locations;
        @import("antfly_platform").sync.lockYielding(&locations.mutex);
        defer locations.mutex.unlock();
        for (prepared.removed) |seg_id| locations.detachLocked(self.alloc, seg_id);
        const snap = @atomicLoad(*index_mod.IndexSnapshot, &self.writer.current, .acquire);
        for (prepared.columns.items) |*column| {
            const index = column.index orelse continue;
            const served = (snap.segmentIndex(column.seg_id) catch null) != null;
            if (!served or locations.segments.contains(column.seg_id)) continue;
            locations.attachLocked(self.alloc, index) catch continue;
            column.index = null;
        }
        locations.advanceLocked(self.alloc);
    }

    fn peerDeletionBitmap(
        self: *PersistentIndex,
        read: *MainTxn,
        dead: *DeadVersions,
        changed: *const std.AutoHashMapUnmanaged(u32, ?[]const u8),
        count: u32,
        versions: ?[]const u64,
    ) !?roaring.RoaringBitmap {
        var bitmap = roaring.RoaringBitmap.init(self.alloc);
        errdefer bitmap.deinit();
        for (0..count) |local| {
            const version = if (versions) |column| column[local] else 0;
            if (version == 0) {
                try bitmap.add(@intCast(local));
                continue;
            }
            const high: u32 = @intCast(version >> 32);
            const slot = try dead.sets.getOrPut(dead.alloc, high);
            if (!slot.found_existing) {
                errdefer _ = dead.sets.remove(high);
                const prior = if (changed.get(high)) |value| value else read.get(.dead, &deadKey(high)) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                slot.value_ptr.* = if (prior) |value| try roaring.RoaringBitmap.fromBytes(dead.alloc, value) else roaring.RoaringBitmap.init(dead.alloc);
            }
            if (slot.value_ptr.contains(@truncate(version))) try bitmap.add(@intCast(local));
        }
        if (bitmap.isEmpty()) {
            bitmap.deinit();
            return null;
        }
        return bitmap;
    }

    /// Brings this process's view up to the index as committed, after
    /// another process committed under its scope: reloads the
    /// native-catalog mirror, publishes the segments and level-0 records
    /// now active (dropping those another process merged away) and derives
    /// every segment's deletions from the dead set. Memory only; the
    /// version rule already decided everything at those commits' tips.
    pub fn refreshFromTip(self: *PersistentIndex) !void {
        if (!self.versioned) return error.UnsupportedRefresh;
        if (self.inline_in_flight.load(.acquire) != 0) return error.UnsupportedRefresh;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        self.lockStorage();
        defer self.unlockStorage();
        try backend.reloadMirror();
        var txn = try self.beginReadMainTxn();
        defer txn.abort();
        var plan = try self.planTipRefresh(&txn);
        defer plan.deinit(self.alloc);
        _ = try self.applyTipRefresh(&plan);
    }

    /// A refresh from the records other writers changed since the mirror
    /// last synced, read at one cut and built without this index's locks.
    pub const PreparedChangeRefresh = struct {
        changes: native_catalog_backend.Backend.SyncedChanges,
        /// Null when nothing this index serves changed.
        delta: ?PreparedPeerDelta,
        /// The changes are ones only a refresh from the tip can apply.
        needs_tip: bool = false,

        pub fn deinit(self: *PreparedChangeRefresh, alloc: Allocator) void {
            if (self.delta) |*delta| delta.deinit(alloc);
            self.changes.deinit();
            self.* = undefined;
        }
    };

    /// The records other writers committed to this index since its mirror
    /// last synced, read and built into a publication without any lock of
    /// this index: a refresh sized by the change. Null when the history is
    /// incomplete or this index keeps none, so only a refresh from the tip
    /// can bring it current.
    pub fn prepareRefreshFromChanges(self: *PersistentIndex) !?PreparedChangeRefresh {
        if (!self.versioned or self.inline_in_flight.load(.acquire) != 0) return null;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return null,
        };
        var changes = (try backend.changesSinceSync(self.alloc)) orelse return null;
        errdefer changes.deinit();
        var delta = self.preparePeerDelta(changes.mutations) catch |err| switch (err) {
            error.UnsupportedRefresh => return .{ .changes = changes, .delta = null, .needs_tip = true },
            else => return err,
        };
        // Checked against the epoch from before the cut was read.
        if (delta) |*prepared| prepared.mirror_epoch = changes.mirror_epoch;
        return .{ .changes = changes, .delta = delta };
    }

    pub const ChangeRefreshOutcome = enum { installed, stale, needs_tip };

    /// Publishes a prepared change refresh if nothing reached the index
    /// since it was read. The caller holds the index's apply lock, as for
    /// `installPreparedRefreshFromTip`; only validation and the swap run
    /// under it.
    /// Like `installPeerDelta`, routing work is left for the caller's
    /// `settleVersionLocations`.
    pub fn installRefreshFromChanges(self: *PersistentIndex, prepared: *PreparedChangeRefresh) !ChangeRefreshOutcome {
        if (prepared.needs_tip) return .needs_tip;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return .needs_tip,
        };
        if (backend.state_epoch.load(.acquire) != prepared.changes.mirror_epoch) return .stale;
        if (prepared.delta) |*delta| {
            if (!(self.installPeerDelta(delta) catch |err| switch (err) {
                // An inline write staged meanwhile; retried once it lands.
                error.UnsupportedRefresh => return .stale,
                else => return err,
            })) return .stale;
        } else if (self.inline_in_flight.load(.acquire) != 0 or self.inline_segments_pending.load(.acquire) != 0) return .stale;
        backend.noteSyncedThrough(prepared.changes.through);
        return .installed;
    }

    /// A refresh from the tip read and planned without any of this index's
    /// locks (`prepareRefreshFromTip`), for `installPreparedRefreshFromTip`
    /// to publish in a short critical section.
    pub const PreparedTipRefresh = struct {
        view: *native_catalog_backend.Backend,
        view_store: backend_erased.NamespaceStore,
        /// The live mirror's epoch when the view was taken.
        mirror_epoch: u64,
        plan: TipRefreshPlan,

        pub fn deinit(self: *PreparedTipRefresh, alloc: Allocator) void {
            self.plan.deinit(alloc);
            self.view_store.deinit();
            native_catalog_backend.Backend.closeTipView(alloc, self.view);
            self.* = undefined;
        }
    };

    /// Reads the file's tip into a private view and plans the refresh from
    /// it: the long part (loading the scope, reading new segments and
    /// deriving their deletions) holds no lock of this index. The caller
    /// keeps the index alive.
    pub fn prepareRefreshFromTip(self: *PersistentIndex) !PreparedTipRefresh {
        if (!self.versioned) return error.UnsupportedRefresh;
        if (self.inline_in_flight.load(.acquire) != 0) return error.UnsupportedRefresh;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        // Taken before the view: anything published after it shows.
        const mirror_epoch = backend.state_epoch.load(.acquire);
        const view = try backend.openTipView(self.alloc);
        errdefer native_catalog_backend.Backend.closeTipView(self.alloc, view);
        var view_store = try view.runtimeNamespaceStore(self.alloc);
        errdefer view_store.deinit();
        var txn = try MainTxn.open(&view_store, true);
        defer txn.abort();
        var plan = try self.planTipRefresh(&txn);
        errdefer plan.deinit(self.alloc);
        if (plan.removed.items.len != 0 or plan.added.items.len != 0 or plan.retained.items.len != 0)
            plan.replacement = try self.writer.prepareSegmentsAgainst(plan.snapshot, self.alloc, plan.removed.items, plan.added.items, plan.retained.items);
        return .{ .view = view, .view_store = view_store, .mirror_epoch = mirror_epoch, .plan = plan };
    }

    /// Publishes a prepared refresh if nothing reached this index since it
    /// was prepared: the live mirror and the writer's snapshot are the ones
    /// it was planned against. False when stale; prepare again. The caller
    /// holds the index's apply lock, which excludes this index's appliers.
    pub fn installPreparedRefreshFromTip(self: *PersistentIndex, prepared: *PreparedTipRefresh) !bool {
        if (self.inline_in_flight.load(.acquire) != 0) return error.UnsupportedRefresh;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => return error.UnsupportedRefresh,
        };
        self.lockStorage();
        defer self.unlockStorage();
        {
            const current = self.writer.acquireSnapshot();
            defer current.release();
            if (current != prepared.plan.snapshot) return false;
        }
        if (!backend.adoptTipView(prepared.view, prepared.mirror_epoch)) return false;
        // Writers publish under `lockStorage`, held here, so the snapshot
        // checked above is still current and this publishes.
        return try self.applyTipRefresh(&prepared.plan);
    }

    /// What a refresh from the tip changes in the writer, planned against
    /// one writer snapshot from one read of the tip. Everything index-sized
    /// is done here, outside the writer lock: new segments' readers and
    /// deletions, and the retained segments' changed tombstones, so one
    /// snapshot publishes membership and liveness together.
    pub const TipRefreshPlan = struct {
        snapshot: *index_mod.IndexSnapshot,
        removed: std.ArrayListUnmanaged(u64) = .empty,
        added: std.ArrayListUnmanaged(index_mod.ReplacementSegmentData) = .empty,
        /// New tombstones of segments already loaded, only where they
        /// changed; published in the same snapshot as `added`.
        retained: std.ArrayListUnmanaged(index_mod.KeptDeletion) = .empty,
        next_segment_id: ?u64 = null,
        /// The replacement snapshot, with its segment metadata and field
        /// statistics, built against `snapshot` without the writer lock
        /// (`prepareRefreshFromTip`). Null for a refresh applied in place.
        replacement: ?index_mod.IndexWriter.PreparedSegmentReplacement = null,

        pub fn deinit(self: *TipRefreshPlan, alloc: Allocator) void {
            if (self.replacement) |*prepared| prepared.abort();
            for (self.added.items) |*replacement| {
                if (replacement.prepared_reader) |*reader| reader.deinit();
                if (replacement.deleted_owned) |*bitmap| bitmap.deinit();
                replacement.data.deinit(alloc);
            }
            self.added.deinit(alloc);
            for (self.retained.items) |*item| item.deinit();
            self.retained.deinit(alloc);
            self.removed.deinit(alloc);
            self.snapshot.release();
            self.* = undefined;
        }
    };

    fn planTipRefresh(self: *PersistentIndex, txn: *MainTxn) !TipRefreshPlan {
        var plan: TipRefreshPlan = .{ .snapshot = self.writer.acquireSnapshot() };
        errdefer plan.deinit(self.alloc);
        var tip = std.AutoHashMapUnmanaged(u64, void).empty;
        defer tip.deinit(self.alloc);
        const active_ids = try self.loadActiveSegmentIds(txn, self.alloc);
        defer self.alloc.free(active_ids);
        for (active_ids) |seg_id| try tip.put(self.alloc, seg_id, {});
        {
            var cursor = txn.openCursor(.l0) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (cursor) |*c| {
                defer c.close();
                var entry = try c.first();
                while (entry) |item| : (entry = try c.next()) {
                    if (item.key.len != 8) return error.InvalidLevel0Segment;
                    try tip.put(self.alloc, l0SegmentId(std.mem.readInt(u64, item.key[0..8], .big)), {});
                }
            }
        }
        var present = std.AutoHashMapUnmanaged(u64, void).empty;
        defer present.deinit(self.alloc);
        var dead = try DeadVersions.load(self.alloc, txn);
        defer dead.deinit();
        for (plan.snapshot.segments) |*segment| {
            try present.put(self.alloc, segment.id, {});
            if (!tip.contains(segment.id)) {
                try plan.removed.append(self.alloc, segment.id);
                continue;
            }
            // Reserved first: the bitmap is owned by nothing until it is in
            // the plan.
            try plan.retained.ensureUnusedCapacity(self.alloc, 1);
            var derived = try derivedDeletionBitmap(self.writer.alloc, segment.reader.encoded(), &dead);
            // Owned here until the plan takes it below.
            var derived_owned = true;
            errdefer if (derived_owned) if (derived) |*bitmap| bitmap.deinit();
            var current = try segment.cloneDeletedState(self.writer.alloc);
            defer if (current.bitmap) |*bitmap| bitmap.deinit();
            // Unchanged tombstones keep the segment's own cell and caches.
            const unchanged = if (derived) |*next| (if (current.bitmap) |*now| next.eql(now) else next.isEmpty()) else current.count == 0;
            if (unchanged) {
                if (derived) |*next| next.deinit();
                derived_owned = false;
                continue;
            }
            plan.retained.appendAssumeCapacity(.{ .id = segment.id, .bitmap = derived orelse roaring.RoaringBitmap.init(self.writer.alloc) });
            derived_owned = false;
        }
        // Segments new here are published with their deletions and readers.
        var tip_it = tip.keyIterator();
        while (tip_it.next()) |seg_id| {
            if (present.contains(seg_id.*)) continue;
            try plan.added.ensureUnusedCapacity(self.alloc, 1);
            const bytes = self.readSegmentBytesAlloc(txn, self.alloc, seg_id.*) catch |err| switch (err) {
                error.NotFound => continue,
                else => return err,
            };
            var data = index_mod.SegmentData.fromOwnedHeap(bytes);
            errdefer data.deinit(self.alloc);
            var reader = try data.initReader(self.writer.alloc);
            errdefer reader.deinit();
            const deleted = try derivedDeletionBitmap(self.writer.alloc, &reader, &dead);
            plan.added.appendAssumeCapacity(.{ .id = seg_id.*, .data = data, .prepared_reader = reader, .deleted_owned = deleted });
        }
        const next_seg_id_bytes = txn.get(.meta, meta_next_seg_id) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (next_seg_id_bytes) |bytes| if (bytes.len >= @sizeOf(u64)) {
            plan.next_segment_id = std.mem.readInt(u64, bytes[0..@sizeOf(u64)], .little);
        };
        return plan;
    }

    /// Under `lockStorage`: one publication, then one pass over the
    /// retained segments' prepared deletions.
    fn applyTipRefresh(self: *PersistentIndex, plan: *TipRefreshPlan) !bool {
        if (plan.replacement) |*prepared| {
            if (!prepared.publishIfCurrent()) {
                plan.replacement = null;
                return false;
            }
            plan.replacement = null;
            // Published: the writer owns the data, readers and deletions.
            plan.added.clearRetainingCapacity();
        } else if (plan.removed.items.len != 0 or plan.added.items.len != 0 or plan.retained.items.len != 0) {
            var prepared = try self.writer.prepareSegmentsManyDataWithKept(plan.removed.items, plan.added.items, plan.retained.items);
            defer prepared.abort();
            prepared.publish();
            // Published: the writer owns the data, readers and deletions.
            plan.added.clearRetainingCapacity();
        }
        if (plan.next_segment_id) |next| self.writer.next_segment_id = @max(self.writer.next_segment_id, next);
        self.version_locations.clear(self.alloc);
        return true;
    }

    pub fn sync(self: *PersistentIndex, force: bool) !void {
        self.lockStorage();
        defer self.unlockStorage();
        try self.main_store_owner.sync(force);
        try self.wal.sync(force);
    }

    pub fn syncMain(self: *PersistentIndex, force: bool) !void {
        self.lockStorage();
        defer self.unlockStorage();
        try self.main_store_owner.sync(force);
    }

    fn readyRetirements(self: *const PersistentIndex) usize {
        const deleter = self.retired_segment_file_deleter orelse return 0;
        return deleter.ready_len.load(.acquire);
    }

    // The queue contains only files whose last reference is gone. No
    // inventory, transaction or storage lock is needed during the unlink.
    // Directory sync and marker deletion remain on the catalog owner.
    fn runRetirementStep(self: *PersistentIndex) bool {
        const deleter = self.retired_segment_file_deleter orelse return false;
        if (self.readyRetirements() == 0 or !deleter.drain_mu.tryLock()) return false;
        defer deleter.drain_mu.unlock();
        return deleter.drainReady(RetiredSegmentFileDeleter.ready_per_boundary) != 0;
    }

    pub fn lsmMaintenanceScore(self: *const PersistentIndex) u64 {
        return @max(self.main_store_owner.lsmMaintenanceScore(), @as(u64, @intFromBool(self.readyRetirements() != 0)));
    }

    pub fn lsmMaintenanceDebtHint(self: *const PersistentIndex) u64 {
        const native: u64 = switch (self.main_store_owner) {
            .mem, .native_catalog => 0,
            .lsm => |handle| handle.backend.maintenanceDebtHint(),
        };
        return native +| self.readyRetirements();
    }

    pub fn nextLsmMaintenanceWakeDelayNsBestEffort(self: *const PersistentIndex) ?u64 {
        if (self.readyRetirements() != 0) return 0;
        return switch (self.main_store_owner) {
            .mem, .native_catalog => null,
            .lsm => |handle| handle.backend.nextMaintenanceWakeDelayNsBestEffort(),
        };
    }

    pub fn readyLsmMaintenanceScoreBestEffort(self: *PersistentIndex, due_only: bool) u64 {
        const score: u64 = @intFromBool(self.readyRetirements() != 0);
        if (!self.storage_mu.tryLock()) return score;
        defer self.unlockStorage();
        const native: u64 = switch (self.main_store_owner) {
            .mem, .native_catalog => 0,
            .lsm => |handle| handle.backend.readyMaintenanceScoreBestEffort(due_only),
        };
        return @max(score, native);
    }

    pub fn refreshLsmMaintenanceDebtHint(self: *PersistentIndex) void {
        switch (self.main_store_owner) {
            .mem, .native_catalog => {},
            .lsm => |handle| handle.backend.refreshMaintenanceDebtHint(),
        }
    }

    pub fn snapshotLsmMaintenanceStats(self: *const PersistentIndex) ?lsm_backend.Backend.MaintenanceStats {
        return self.main_store_owner.snapshotLsmMaintenanceStats();
    }

    pub fn snapshotLsmWriteStats(self: *const PersistentIndex) ?lsm_backend.Backend.WriteStats {
        return self.main_store_owner.snapshotLsmWriteStats();
    }

    pub fn snapshotLsmOpenStats(self: *const PersistentIndex) ?lsm_backend.Backend.OpenStats {
        return self.main_store_owner.snapshotLsmOpenStats();
    }

    pub fn checkpointLsmWalAfterDurableBoundary(self: *PersistentIndex) !void {
        try self.main_store_owner.checkpointLsmWalAfterDurableBoundary();
        try self.wal.checkpointLsmWalAfterDurableBoundary();
    }

    pub const NativeCheckpoints = struct {
        main: lsm_backend.Backend.NativeCheckpoint,
        wal: lsm_backend.Backend.NativeCheckpoint,
        segments: ?NativeSegmentCheckpoint,

        pub fn deinit(self: *NativeCheckpoints) void {
            if (self.segments) |*segments| segments.deinit();
            self.wal.deinit();
            self.main.deinit();
            self.* = undefined;
        }
    };

    /// A retained writer snapshot pins every active immutable segment and its
    /// mapped bytes. Retired cleanup cannot unlink the selected generation
    /// until this owner is released after off-fence materialization.
    pub const NativeSegmentCheckpoint = struct {
        snapshot: *index_mod.IndexSnapshot,
        source_root: []u8,
        protected: bool = false,

        /// Consumes the writer reference. The segment file store and its
        /// path can close while this checkpoint is awaiting publication.
        fn init(pinned: *index_mod.IndexSnapshot, root: []const u8, protected: bool) !NativeSegmentCheckpoint {
            errdefer pinned.release();
            return .{ .snapshot = pinned, .source_root = try pinned.alloc.dupe(u8, root), .protected = protected };
        }

        fn physicalSource(self: *const NativeSegmentCheckpoint, data: index_mod.SegmentData) !index_mod.SegmentSource {
            return if (self.protected) protected_text.ciphertext(data.source()) else data.source();
        }

        pub fn protectedFileIdentity(self: *const NativeSegmentCheckpoint, data: index_mod.SegmentData) !?storage_io.NativeFileIdentity {
            return if (self.protected) try protected_text.fileIdentity(data.source()) else null;
        }

        pub fn seal(self: *const NativeSegmentCheckpoint, alloc: Allocator, io: std.Io, destination_root: []const u8, cancellation: CancellationToken) !u64 {
            try fs_paths.createDirPathPortable(io, destination_root);
            var total: u64 = 0;
            for (self.snapshot.segments) |segment| {
                try cancellation.check();
                const source = try std.fmt.allocPrint(alloc, "{s}/{d}.seg", .{ self.source_root, segment.id });
                defer alloc.free(source);
                const target = try std.fmt.allocPrint(alloc, "{s}/{d}.seg", .{ destination_root, segment.id });
                defer alloc.free(target);
                const identity = try self.protectedFileIdentity(segment.data);
                try std.Io.Dir.hardLink(.cwd(), source, .cwd(), target, io, .{});
                errdefer std.Io.Dir.cwd().deleteFile(io, target) catch {};
                if (identity) |expected| try expected.verifyLink(io, target);
                total = std.math.add(u64, total, (try self.physicalSource(segment.data)).len()) catch return error.FileTooBig;
            }
            try fs_paths.syncDirPortable(io, destination_root);
            return total;
        }

        pub fn deinit(self: *NativeSegmentCheckpoint) void {
            self.snapshot.alloc.free(self.source_root);
            self.snapshot.release();
            self.* = undefined;
        }

        pub fn materialize(
            self: *const NativeSegmentCheckpoint,
            alloc: Allocator,
            io: std.Io,
            destination_root: []const u8,
            cancellation: CancellationToken,
        ) !u64 {
            return try self.materializeWithSink(alloc, io, destination_root, cancellation, null);
        }

        pub fn materializeWithSink(
            self: *const NativeSegmentCheckpoint,
            alloc: Allocator,
            io: std.Io,
            destination_root: []const u8,
            cancellation: CancellationToken,
            sink: ?native_artifact_sink.Sink,
        ) !u64 {
            try fs_paths.createDirPathPortable(io, destination_root);
            var total: u64 = 0;
            for (self.snapshot.segments) |*segment| {
                try cancellation.check();
                const destination = try std.fmt.allocPrint(alloc, "{s}/{d}.seg", .{ destination_root, segment.id });
                defer alloc.free(destination);
                var file = try fs_paths.createFilePortable(io, destination, .{ .truncate = true });
                defer file.close(io);
                var writer_buffer: [16 * 1024]u8 = undefined;
                var writer = file.writer(io, &writer_buffer);
                var hash = native_artifact_sink.Sha256.init(.{});
                var read_buffer: [64 * 1024]u8 = undefined;
                var offset: u64 = 0;
                const source = try self.physicalSource(segment.data);
                while (offset < source.len()) {
                    try cancellation.check();
                    const bytes = read_buffer[0..@intCast(@min(read_buffer.len, source.len() - offset))];
                    try source.readInto(offset, bytes);
                    try writer.interface.writeAll(bytes);
                    if (sink != null) hash.update(bytes);
                    offset += bytes.len;
                }
                try writer.end();
                try file.sync(io);
                if (sink) |active| {
                    var digest: [native_artifact_sink.Sha256.digest_length]u8 = undefined;
                    hash.final(&digest);
                    try active.record(destination, source.len(), digest);
                }
                total = std.math.add(u64, total, source.len()) catch
                    return error.FileTooBig;
            }
            try fs_paths.syncDirPortable(io, destination_root);
            return total;
        }
    };

    /// Pins both stores which make up a persistent text-index generation.
    /// The caller keeps mutation admission fenced only for this bounded
    /// manifest/run-reference operation; materialization happens later.
    pub fn pinNativeCheckpoints(self: *PersistentIndex) !NativeCheckpoints {
        const wal_trace_scope = wal_trace.scope(.artifact_pin);
        defer wal_trace_scope.end();
        self.lockStorage();
        defer self.unlockStorage();
        var segments: ?NativeSegmentCheckpoint = if (self.segment_files) |*store|
            try NativeSegmentCheckpoint.init(self.writer.acquireSnapshot(), store.root_dir, store.protection != null)
        else
            null;
        errdefer if (segments) |*checkpoint| checkpoint.deinit();
        var main = try self.main_store_owner.pinNativeCheckpoint();
        errdefer main.deinit();
        const wal = try self.wal.pinNativeCheckpoint();
        return .{ .main = main, .wal = wal, .segments = segments };
    }

    pub fn snapshotLsmNativeStorageStats(self: *const PersistentIndex) ?lsm_backend.NativeStorageStats {
        return self.main_store_owner.snapshotLsmNativeStorageStats();
    }

    pub fn runLsmMaintenanceStep(self: *PersistentIndex) !bool {
        if (self.runRetirementStep()) return true;
        self.lockStorage();
        defer self.unlockStorage();
        return try self.main_store_owner.runLsmMaintenanceStep();
    }

    pub fn runLsmMaintenanceStepBestEffort(self: *PersistentIndex, due_only: bool) !bool {
        if (self.runRetirementStep()) return true;
        if (!self.storage_mu.tryLock()) return false;
        defer self.unlockStorage();
        return try self.main_store_owner.runLsmMaintenanceStepBestEffort(due_only);
    }

    /// Index a pre-built segment (WAL-protected, durable after return).
    pub fn indexSegment(self: *PersistentIndex, segment_bytes: []const u8) !void {
        const owned = try self.alloc.dupe(u8, segment_bytes);
        try self.indexSegmentOwned(owned);
    }

    /// WS4 phase 2: this index's own catalog scope string -- the same
    /// value `openMainStore` passed as `native_catalog_backend.Options.
    /// scope` -- when `main_backend == .native_catalog`, else `null`. A
    /// caller building `commit_participant.IndexCatalogMutation`s for this
    /// index's segment/range/active-set records must scope them exactly
    /// the same way `native_catalog_sink.zig`'s `Sink.submit` does, or
    /// they will not be found by this index's own reads.
    /// Reads a batch of version-map keys at one committed catalog cut.
    pub fn loadVersionsAtTip(self: *PersistentIndex, alloc: Allocator, keys: []const []const u8, versions: []?u64) !void {
        std.debug.assert(keys.len == versions.len);
        @memset(versions, null);
        if (!self.versioned or !self.resolvesAtTip()) return;
        const backend = switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            .mem, .lsm => return,
        };
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const lookups = try scratch.alloc(native_catalog_backend.Mutation, keys.len);
        for (keys, lookups) |key, *lookup| lookup.* = .{ .namespace = native_catalog_backend.tip_namespace, .key = key };
        const values = try scratch.alloc(?[]const u8, keys.len);
        try backend.loadCommittedValues(scratch, lookups, values);
        for (values, versions) |value, *version| if (value) |bytes| {
            version.* = try DocVersion.decode(bytes);
        };
    }

    pub fn nativeCatalogScope(self: *const PersistentIndex) ?[]const u8 {
        return switch (self.main_store_owner) {
            .native_catalog => |backend| backend.scope,
            .mem, .lsm => null,
        };
    }

    /// WS4 phase 2: syncs this index's `.native_catalog` backend's own
    /// in-memory read mirror with mutations an external transaction
    /// already committed durably (see `native_catalog_backend.zig`'s
    /// `Backend.applyExternallyCommittedMutations`, which this forwards
    /// to) -- the step a caller using `commit_participant.View.
    /// putIndexCatalog` instead of this index's own `MainTxn` must run
    /// after that commit succeeds, so this index's own reads (segment
    /// ranges, the active set, the seal) see it. A no-op, not an error,
    /// on every other backend.
    pub fn applyExternallyCommittedMutationsIfNativeCatalog(self: *PersistentIndex, mutations: []const native_catalog_backend.Mutation) !void {
        switch (self.main_store_owner) {
            .native_catalog => |backend| try backend.applyExternallyCommittedMutations(mutations),
            .mem, .lsm => {},
        }
    }

    /// A small ("inline") segment publication prepared for a
    /// `.native_catalog` index, built OUTSIDE any lock and without
    /// committing anything: `prepareInlineSegmentPublication` below
    /// reserves a segment id, computes the key range, and stages every
    /// mutation `persistSegment`/`updateActiveSegments` would otherwise
    /// write through its own `MainTxn` -- as a plain, backend-agnostic
    /// `native_catalog_backend.Mutation` list a caller folds into an
    /// externally-owned native transaction via `commit_participant.View.
    /// putIndexCatalog`, instead of this index opening and committing its
    /// own. Exactly one of `installInlineSegmentPublication` (the
    /// mutations committed durably) or `abort` (they did not) must run
    /// exactly once for every value this returns.
    /// One inline write's level-0 segment: a single record keyed by its
    /// first version, so it needs no segment id, range, active marker or
    /// counter, and nothing in it depends on another writer. The in-memory
    /// snapshot entry is prepared only at install, so no writer lock is held
    /// across the commit.
    pub const InlineSegmentPublication = struct {
        seg_id: u64,
        l0_key: [8]u8,
        segment_bytes: []u8,
        /// Parsed once at prepare and handed to the snapshot at install.
        reader: ?segment_mod.SegmentReader,
        /// Every copy the segment publishes (keys in `copies_arena`), decided
        /// at the commit's tip by the caller's resolver.
        copies_arena: std.heap.ArenaAllocator,
        copies: []const VersionedChange,
        index: *PersistentIndex,

        /// Valid only while `self` stays at this address.
        pub fn mutations(self: *const InlineSegmentPublication) [1]native_catalog_backend.Mutation {
            return .{.{ .namespace = l0_namespace, .key = &self.l0_key, .value = self.segment_bytes }};
        }

        /// Discards a publication whose mutations were never committed.
        pub fn abort(self: *InlineSegmentPublication, alloc: Allocator) void {
            if (self.reader) |*reader| reader.deinit();
            alloc.free(self.segment_bytes);
            self.copies_arena.deinit();
            self.index.finishPendingSegment();
            self.* = undefined;
        }
    };

    /// Builds `segment_bytes`'s level-0 publication. Takes ownership of
    /// `segment_bytes` on success (freed by `abort`, or transferred into the
    /// writer snapshot by `installInlineSegmentPublication`).
    pub fn prepareInlineSegmentPublication(self: *PersistentIndex, segment_bytes: []u8) !InlineSegmentPublication {
        if (self.read_only) return error.ReadOnly;
        if (self.main_backend != .native_catalog) return error.NotNativeCatalogBackend;
        if (!self.versioned) return error.InlineTextPublicationUnsupported;
        std.debug.assert(self.segment_files == null);
        var copies_arena = std.heap.ArenaAllocator.init(self.alloc);
        errdefer copies_arena.deinit();
        var reader = try segment_mod.SegmentReader.init(self.alloc, segment_bytes);
        errdefer reader.deinit();
        const copies = try readerCopiesAlloc(copies_arena.allocator(), &reader);
        if (copies.len == 0) return error.InlineTextPublicationUnsupported;
        var first = copies[0].version;
        for (copies) |copy| first = @min(first, copy.version);
        const seg_id = l0SegmentId(first);
        _ = self.inline_segments_pending.fetchAdd(1, .acq_rel);
        if (self.nativeCatalogBackend()) |backend| backend.beginPendingDecision();
        return .{
            .seg_id = seg_id,
            .l0_key = l0Key(seg_id),
            .segment_bytes = segment_bytes,
            .reader = reader,
            .copies_arena = copies_arena,
            .copies = copies,
            .index = self,
        };
    }

    /// The committed counter value for a publication of `count` segments
    /// starting at `first`.
    pub fn nextSegmentIdValue(first: u64, count: u64) [8]u8 {
        return std.mem.toBytes(std.mem.nativeToLittle(u64, first + count));
    }

    pub fn decodeNextSegmentId(bytes: []const u8) !u64 {
        if (bytes.len != 8) return error.InvalidSegmentCounter;
        return std.mem.littleToNative(u64, std.mem.bytesToValue(u64, bytes[0..8]));
    }

    pub const next_segment_id_key = meta_next_seg_id;

    /// Inline writes of this process are between commit and install, so
    /// `refreshFromTip` refuses until they land or are dropped.
    pub fn inlinePublicationsPending(self: *const PersistentIndex) bool {
        return self.inline_in_flight.load(.acquire) != 0 or self.inline_segments_pending.load(.acquire) != 0;
    }

    /// Whether `refreshFromTip` can ever succeed for this index.
    pub fn refreshesFromTip(self: *const PersistentIndex) bool {
        return self.versioned and self.main_store_owner == .native_catalog;
    }

    /// Applies committed tombstones to this process's loaded copy of
    /// `seg_id` (a segment it has not loaded is refreshed from the file).
    pub fn applyCommittedDeletes(self: *PersistentIndex, seg_id: u64, local_ids: []const u32) void {
        self.writer.applyCommittedDeletes(seg_id, local_ids) catch |err| {
            std.log.err("full-text committed deletes could not be applied in memory seg={d} err={s}", .{ seg_id, @errorName(err) });
        };
    }

    /// Forces this index's in-memory mirror to reload from the file.
    /// The last pending level-0 publication landed or was dropped: no older
    /// install can arrive, so recorded decision stamps are no longer needed.
    fn finishPendingSegment(self: *PersistentIndex) void {
        _ = self.inline_segments_pending.fetchSub(1, .acq_rel);
        if (self.nativeCatalogBackend()) |backend| backend.finishPendingDecision();
    }

    fn nativeCatalogBackend(self: *PersistentIndex) ?*native_catalog_backend.Backend {
        return switch (self.main_store_owner) {
            .native_catalog => |backend| backend,
            else => null,
        };
    }

    fn invalidateNativeCatalogMirror(self: *PersistentIndex) void {
        switch (self.main_store_owner) {
            .native_catalog => |backend| backend.invalidateMirror(),
            else => {},
        }
    }

    /// Publishes a committed level-0 segment. Its copies are deleted when
    /// they were dead at their own commit (`resolution`) or a later commit
    /// killed them before this install (`VersionLocations.parked`): installs
    /// can run out of commit order, and nothing here reads the tip.
    pub fn installInlineSegmentPublication(self: *PersistentIndex, publication: *InlineSegmentPublication, resolution: ?*const VersionResolution) !void {
        var deleted = self.inlineDeletionBitmap(publication.copies, resolution) catch |err| {
            publication.abort(self.alloc);
            self.invalidateNativeCatalogMirror();
            return err;
        };
        defer if (deleted) |*bitmap| bitmap.deinit();
        var replacement = [_]index_mod.ReplacementSegmentData{.{
            .id = publication.seg_id,
            .data = index_mod.SegmentData.fromOwnedHeap(publication.segment_bytes),
            .deleted = if (deleted) |*bitmap| bitmap else null,
            .prepared_reader = publication.reader,
        }};
        publication.copies_arena.deinit();
        publication.* = undefined;
        defer self.finishPendingSegment();
        var prepared = self.writer.prepareSegmentsManyData(&.{}, &replacement) catch |err| {
            if (replacement[0].prepared_reader) |*reader| reader.deinit();
            replacement[0].data.deinit(self.alloc);
            self.invalidateNativeCatalogMirror();
            return err;
        };
        prepared.publish();
    }

    fn inlineDeletionBitmap(self: *PersistentIndex, copies: []const VersionedChange, resolution: ?*const VersionResolution) !?roaring.RoaringBitmap {
        var bitmap = roaring.RoaringBitmap.init(self.alloc);
        errdefer bitmap.deinit();
        // One set of the commit's deaths, so a batch that overwrites many
        // documents (a copy and a death each) costs their sum, not product.
        var dead_at_commit: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer dead_at_commit.deinit(self.alloc);
        if (resolution) |r| try r.collectDeadAtCommit(self.alloc, &dead_at_commit);
        const locations = &self.version_locations;
        @import("antfly_platform").sync.lockYielding(&locations.mutex);
        defer locations.mutex.unlock();
        for (copies, 0..) |copy, local| {
            const parked = locations.parked.remove(copy.version);
            if (parked or dead_at_commit.contains(copy.version)) try bitmap.add(@intCast(local));
        }
        if (bitmap.isEmpty()) {
            bitmap.deinit();
            return null;
        }
        return bitmap;
    }

    /// Like indexSegment(), but takes ownership of segment_bytes.
    pub fn indexSegmentOwned(self: *PersistentIndex, segment_bytes: []u8) !void {
        self.lockStorage();
        defer self.unlockStorage();

        var owned: ?[]u8 = segment_bytes;
        defer if (owned) |buf| self.alloc.free(buf);

        if (self.active_rebuild_page) |page| {
            const id = try self.reserveSegmentId();
            var data = if (self.segment_files != null)
                try self.materializeSegmentData(id, owned.?)
            else blk: {
                const value = index_mod.SegmentData.fromOwnedHeap(owned.?);
                owned = null;
                break :blk value;
            };
            errdefer {
                data.deinit(self.alloc);
                self.deleteSegmentFile(id);
            }
            try page.segments.append(self.alloc, .{ .id = id, .data = data });
            return;
        }

        const profile_enabled = benchPersistentPublishEnabled();
        const total_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        var wal_append_ns: u64 = 0;
        var reserve_id_ns: u64 = 0;
        var materialize_ns: u64 = 0;
        var persist_ns: u64 = 0;
        var writer_publish_ns: u64 = 0;
        const begin_write_ns: u64 = 0;
        const build_sink_ns: u64 = 0;
        const finish_write_ns: u64 = 0;
        const map_segment_ns: u64 = 0;
        const key_range_ns: u64 = 0;
        var wal_truncate_ns: u64 = 0;
        const uses_segment_wal = self.segment_files == null;

        // 1. Write inline segment bytes to WAL. File-backed segments are
        // atomically published before the active metadata commit, so replay can
        // recover from metadata alone and orphan pre-commit files are harmless.
        const lsn = if (uses_segment_wal) blk: {
            const wal_append_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
            const wal_trace_scope = wal_trace.scope(.lsm_wal);
            defer wal_trace_scope.end();
            const appended_lsn = try self.wal.append(owned.?);
            wal_trace.recordCommit();
            if (profile_enabled) wal_append_ns = platform_time.monotonicNs() - wal_append_start_ns;
            break :blk appended_lsn;
        } else self.committed_lsn;

        // 2. Allocate the segment ID: at the tip for a native catalog index,
        // where another process may be publishing to it too.
        const reserve_id_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        const seg_id = if (self.keepsDocMap()) try self.reserveSegmentId() else blk: {
            self.writer.lockMutex();
            defer self.writer.mu.unlock();
            const id = self.writer.next_segment_id;
            self.writer.next_segment_id += 1;
            break :blk id;
        };
        if (profile_enabled) reserve_id_ns = platform_time.monotonicNs() - reserve_id_start_ns;

        // 3. Publish immutable file-backed segment bytes before metadata becomes visible.
        var segment_data: ?index_mod.SegmentData = null;
        if (self.segment_files != null) {
            const materialize_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
            const wal_trace_scope = wal_trace.scope(.artifact_stage);
            defer wal_trace_scope.end();
            segment_data = try self.materializeSegmentData(seg_id, owned.?);
            segment_data.?.madviseAccessPattern();
            if (profile_enabled) materialize_ns = platform_time.monotonicNs() - materialize_start_ns;
        } else {
            segment_data = index_mod.SegmentData.fromOwnedHeap(owned.?);
            owned = null;
        }
        var rollback_segment = true;
        errdefer {
            if (rollback_segment) {
                if (segment_data) |*data| data.deinit(self.alloc);
                if (self.segment_files != null) self.deleteSegmentFile(seg_id);
            }
        }

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        if (self.segment_files == null) try txn.stageInlineSegment(self.alloc, seg_id, &segment_data.?);
        var replacement = [_]index_mod.ReplacementSegmentData{.{
            .id = seg_id,
            .data = segment_data.?,
        }};
        var writer_publication = try self.writer.prepareSegmentsManyData(&.{}, &replacement);
        defer writer_publication.abort();
        var resolution = VersionResolution.init(self);
        defer resolution.deinit();

        // 4. Persist metadata.
        const persist_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        {
            const wal_trace_scope = wal_trace.scope(.artifact_link);
            defer wal_trace_scope.end();
            try self.persistSegment(&txn, seg_id, owned orelse segment_data.?.bytes(), lsn, &resolution);
        }
        if (profile_enabled) persist_ns = platform_time.monotonicNs() - persist_start_ns;

        // 5. Every fallible snapshot allocation was staged before catalog
        // commit. Publication is now infallible and transfers segment_data.
        const writer_publish_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        writer_publication.publish();
        resolution.install();
        segment_data = null;
        rollback_segment = false;
        if (profile_enabled) writer_publish_ns = platform_time.monotonicNs() - writer_publish_start_ns;

        // 6. Truncate WAL
        if (uses_segment_wal) {
            const wal_truncate_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
            const wal_trace_scope = wal_trace.scope(.replay_retirement);
            defer wal_trace_scope.end();
            try self.wal.truncate(lsn);
            if (profile_enabled) wal_truncate_ns = platform_time.monotonicNs() - wal_truncate_start_ns;
        }

        if (profile_enabled) {
            std.log.info(
                "antfly_bench_text_publish seg_id={d} bytes={d} total_ms={d} wal_append_ms={d} reserve_id_ms={d} materialize_ms={d} begin_write_ms={d} build_sink_ms={d} finish_write_ms={d} map_segment_ms={d} key_range_ms={d} persist_ms={d} writer_publish_ms={d} wal_truncate_ms={d} file_backed={} uses_segment_wal={}",
                .{
                    seg_id,
                    segment_bytes.len,
                    nsToMs(platform_time.monotonicNs() - total_start_ns),
                    nsToMs(wal_append_ns),
                    nsToMs(reserve_id_ns),
                    nsToMs(materialize_ns),
                    nsToMs(begin_write_ns),
                    nsToMs(build_sink_ns),
                    nsToMs(finish_write_ns),
                    nsToMs(map_segment_ns),
                    nsToMs(key_range_ns),
                    nsToMs(persist_ns),
                    nsToMs(writer_publish_ns),
                    nsToMs(wal_truncate_ns),
                    self.segment_files != null,
                    uses_segment_wal,
                },
            );
        }
    }

    /// Build and publish one segment directly into the persistent segment
    /// artifact when native segment files are available.
    ///
    /// Backends with owned native files map the final artifact. Lite transfers
    /// an independent staging-inode lease. Providers without either capability
    /// fall back to heap-backed `indexSegmentOwned`.
    pub fn indexSegmentFromSinkBuilder(
        self: *PersistentIndex,
        ctx: *anyopaque,
        build_fn: SegmentSinkBuildFn,
    ) !usize {
        if (builtin.os.tag == .freestanding or !self.supportsFileBackedSegmentArtifacts()) {
            var sink_impl = segment_mod.MemorySegmentSink.init(self.alloc);
            errdefer sink_impl.deinit();
            var sink = sink_impl.sink();
            try build_fn(ctx, &sink);
            const segment_len = sink.len();
            const owned = try sink_impl.finishOwned();
            try self.indexSegmentOwned(owned);
            return segment_len;
        }

        const profile_enabled = benchPersistentPublishEnabled();
        const total_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        var reserve_id_ns: u64 = 0;
        var materialize_ns: u64 = 0;
        var begin_write_ns: u64 = 0;
        var build_sink_ns: u64 = 0;
        var finish_write_ns: u64 = 0;
        var map_segment_ns: u64 = 0;
        var key_range_ns: u64 = 0;
        var persist_ns: u64 = 0;
        var writer_publish_ns: u64 = 0;

        const reserve_id_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        const seg_id = try self.reserveSegmentId();
        if (profile_enabled) reserve_id_ns = platform_time.monotonicNs() - reserve_id_start_ns;
        var rollback_segment = true;
        errdefer if (rollback_segment) self.deleteSegmentFile(seg_id);

        const store = &self.segment_files.?;
        var publication_admission: ?NativeSegmentPublicationAdmission = if (store.protection != null) null else if (store.storage_owner) |owner|
            try NativeSegmentPublicationAdmission.init(owner)
        else
            null;
        defer if (publication_admission) |*admission| admission.deinit();
        const path = try store.pathAlloc(seg_id);
        defer store.allocator.free(path);

        const materialize_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        const begin_write_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        var writer = if (publication_admission) |*admission|
            try admission.beginAtomicWrite(self.alloc, path)
        else
            try store.beginWrite(self.alloc, path, seg_id);
        if (profile_enabled) begin_write_ns = platform_time.monotonicNs() - begin_write_start_ns;
        var writer_active = true;
        errdefer if (writer_active) writer.abort();

        if (writer.vtable.finish_source != null or writer.vtable.finish_mapped != null) writer.setCacheIntent(.cold_sequential);
        var sink_adapter = AtomicSegmentSink.init(self.alloc, &writer);
        defer sink_adapter.deinit();
        var sink = sink_adapter.sink();
        const build_sink_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        try build_fn(ctx, &sink);
        const segment_len = sink.len();
        try sink_adapter.flush();
        if (profile_enabled) build_sink_ns = platform_time.monotonicNs() - build_sink_start_ns;

        writer_active = false;
        const finish_write_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        const finished_source = if (writer.vtable.finish_source != null) try writer.finishSource() else null;
        const finished_mapping = if (finished_source != null) null else if (writer.vtable.finish_mapped != null) try writer.finishMapped() else blk: {
            try writer.finish();
            break :blk null;
        };
        if (profile_enabled) finish_write_ns = platform_time.monotonicNs() - finish_write_start_ns;
        if (profile_enabled) materialize_ns = platform_time.monotonicNs() - materialize_start_ns;

        const map_segment_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        var segment_data: ?index_mod.SegmentData = if (finished_source) |source|
            .fromNative(source)
        else if (finished_mapping) |artifact|
            .fromMappedArtifact(artifact)
        else if (publication_admission) |*admission|
            .fromMapped(try admission.mapFile(path))
        else
            try store.openPublishedSource(path, seg_id);
        segment_data.?.madviseAccessPattern();
        if (profile_enabled) map_segment_ns = platform_time.monotonicNs() - map_segment_start_ns;
        errdefer {
            if (segment_data) |*data| data.deinit(self.alloc);
        }

        const key_range_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        var key_range = extractSegmentDataKeyRange(self.alloc, segment_data.?) catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment key-range scan failed: {s}", .{@errorName(err)});
            return err;
        };
        if (profile_enabled) key_range_ns = platform_time.monotonicNs() - key_range_start_ns;
        defer key_range.deinit(self.alloc);

        if (self.active_rebuild_page) |page| {
            try page.segments.append(self.alloc, .{ .id = seg_id, .data = segment_data.? });
            segment_data = null;
            rollback_segment = false;
            return segment_len;
        }

        var replacement = [_]index_mod.ReplacementSegmentData{.{
            .id = seg_id,
            .data = segment_data.?,
        }};
        var writer_publication = try self.writer.prepareSegmentsManyData(&.{}, &replacement);
        defer writer_publication.abort();

        const persist_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        self.lockStorage();
        defer self.unlockStorage();
        var txn = self.beginWriteMainTxn() catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment catalog transaction failed: {s}", .{@errorName(err)});
            return err;
        };
        errdefer txn.abort();
        self.saveSegmentRange(&txn, seg_id, key_range) catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment key-range publish failed: {s}", .{@errorName(err)});
            return err;
        };
        self.updateActiveSegments(&txn, seg_id, .add) catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment active-set publish failed: {s}", .{@errorName(err)});
            return err;
        };
        const lsn_bytes = std.mem.toBytes(std.mem.nativeToLittle(u64, self.committed_lsn));
        txn.put(.meta, meta_committed_lsn, &lsn_bytes) catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment checkpoint publish failed: {s}", .{@errorName(err)});
            return err;
        };
        txn.commit() catch |err| {
            if (builtin.os.tag != .freestanding) std.log.err("text segment catalog commit failed: {s}", .{@errorName(err)});
            return err;
        };
        if (profile_enabled) persist_ns = platform_time.monotonicNs() - persist_start_ns;

        const writer_publish_start_ns = if (profile_enabled) platform_time.monotonicNs() else 0;
        writer_publication.publish();
        segment_data = null;
        rollback_segment = false;
        if (profile_enabled) writer_publish_ns = platform_time.monotonicNs() - writer_publish_start_ns;

        if (profile_enabled) {
            std.log.info(
                "antfly_bench_text_publish seg_id={d} bytes={d} total_ms={d} wal_append_ms={d} reserve_id_ms={d} materialize_ms={d} begin_write_ms={d} build_sink_ms={d} finish_write_ms={d} map_segment_ms={d} key_range_ms={d} persist_ms={d} writer_publish_ms={d} wal_truncate_ms={d} file_backed={} uses_segment_wal={}",
                .{
                    seg_id,
                    segment_len,
                    nsToMs(platform_time.monotonicNs() - total_start_ns),
                    0,
                    nsToMs(reserve_id_ns),
                    nsToMs(materialize_ns),
                    nsToMs(begin_write_ns),
                    nsToMs(build_sink_ns),
                    nsToMs(finish_write_ns),
                    nsToMs(map_segment_ns),
                    nsToMs(key_range_ns),
                    nsToMs(persist_ns),
                    nsToMs(writer_publish_ns),
                    0,
                    true,
                    false,
                },
            );
        }
        return segment_len;
    }

    /// Get current snapshot (lock-free, delegates to IndexWriter).
    pub fn snapshot(self: *PersistentIndex) *index_mod.IndexSnapshot {
        return self.writer.snapshot();
    }

    /// Search sees the last complete replay. Merge and maintenance must
    /// continue to use acquireSnapshot to track the writer's working tip.
    pub fn acquireQuerySnapshot(self: *PersistentIndex) *index_mod.IndexSnapshot {
        return self.writer.acquireQuerySnapshot();
    }

    pub fn acquireSnapshot(self: *PersistentIndex) *index_mod.IndexSnapshot {
        return self.writer.acquireSnapshot();
    }

    pub fn walStatsSnapshot(self: *PersistentIndex) wal_mod.WalStats {
        return self.wal.statsSnapshot();
    }

    pub fn commitStatsSnapshot(self: *PersistentIndex) ?CommitStats {
        return self.main_store_owner.commitStatsSnapshot();
    }

    pub fn statsSnapshot(self: *PersistentIndex) PersistentIndexStats {
        return .{
            .wal = self.wal.statsSnapshot(),
            .main_commit = self.main_store_owner.commitStatsSnapshot(),
        };
    }

    pub fn memoryStatsSnapshot(self: *PersistentIndex) PersistentIndexMemoryStats {
        const residency = self.writer.mappedResidencyStats();
        return .{
            .segment_virtual_mapped_bytes = residency.virtual_mapped_bytes,
            .segment_estimated_resident_bytes = residency.estimated_resident_bytes,
            .segment_recently_touched_bytes = residency.recently_touched_bytes,
            .segment_cold_mapped_bytes = residency.cold_mapped_bytes,
            .segment_residency_evictions = residency.eviction_count,
        };
    }

    pub fn activeSegmentRanges(self: *PersistentIndex, alloc: Allocator) ![]SegmentKeyRange {
        return self.activeSegmentRangesRepairing(alloc, true, false);
    }

    fn activeSegmentRangesRepairing(
        self: *PersistentIndex,
        alloc: Allocator,
        repair_stale: bool,
        storage_locked: bool,
    ) ![]SegmentKeyRange {
        var did_repair = false;
        while (true) {
            const ranges = self.loadActiveSegmentRangesSkippingMissing(alloc, repair_stale, storage_locked) catch |err| switch (err) {
                error.StaleActiveSegments => {
                    if (did_repair) return err;
                    did_repair = true;
                    continue;
                },
                else => return err,
            };
            return ranges;
        }
    }

    fn loadActiveSegmentRangesSkippingMissing(
        self: *PersistentIndex,
        alloc: Allocator,
        repair_stale: bool,
        storage_locked: bool,
    ) ![]SegmentKeyRange {
        var txn = try self.beginReadMainTxn();
        var txn_open = true;
        defer if (txn_open) txn.abort();

        const active_ids = try self.loadActiveSegmentIds(&txn, alloc);
        defer alloc.free(active_ids);

        var ranges = std.ArrayListUnmanaged(SegmentKeyRange).empty;
        errdefer {
            for (ranges.items) |*range| range.deinit(alloc);
            ranges.deinit(alloc);
        }
        var stale_ids = std.ArrayListUnmanaged(u64).empty;
        defer stale_ids.deinit(alloc);

        for (active_ids) |seg_id| {
            const range = self.loadSegmentRange(&txn, alloc, seg_id) catch |err| switch (err) {
                error.NotFound => {
                    if (!repair_stale) return err;
                    try stale_ids.append(alloc, seg_id);
                    continue;
                },
                else => return err,
            };
            try ranges.append(alloc, range);
        }
        if (stale_ids.items.len > 0) {
            txn.abort();
            txn_open = false;
            std.log.warn("persistent index pruning {d} active segment references with missing range/data", .{
                stale_ids.items.len,
            });
            if (storage_locked) {
                try self.pruneMissingActiveSegmentsLocked(stale_ids.items);
            } else {
                try self.pruneMissingActiveSegments(stale_ids.items);
            }
            return error.StaleActiveSegments;
        }
        return try ranges.toOwnedSlice(alloc);
    }

    pub fn classifyActiveSegmentsForSplit(
        self: *PersistentIndex,
        alloc: Allocator,
        split_key: []const u8,
    ) ![]SegmentSplitPlanEntry {
        const ranges = try self.activeSegmentRanges(alloc);
        defer {
            for (ranges) |*range| range.deinit(alloc);
            alloc.free(ranges);
        }

        var plan = try alloc.alloc(SegmentSplitPlanEntry, ranges.len);
        errdefer {
            for (plan) |*entry| {
                if (entry.min_doc_key.len > 0) alloc.free(entry.min_doc_key);
                if (entry.max_doc_key.len > 0) alloc.free(entry.max_doc_key);
            }
            alloc.free(plan);
        }
        for (plan) |*entry| {
            entry.* = .{
                .seg_id = 0,
                .min_doc_key = &.{},
                .max_doc_key = &.{},
                .class = .mixed,
            };
        }

        for (ranges, 0..) |range, i| {
            plan[i] = .{
                .seg_id = range.seg_id,
                .min_doc_key = try alloc.dupe(u8, range.min_doc_key),
                .max_doc_key = try alloc.dupe(u8, range.max_doc_key),
                .class = classifySegmentRange(range.min_doc_key, range.max_doc_key, split_key),
            };
        }
        // Level-0 segments have no range record: read it from their bytes.
        const level0 = try self.level0SegmentRangesAlloc(alloc);
        defer {
            for (level0) |*range| range.deinit(alloc);
            alloc.free(level0);
        }
        if (level0.len == 0) return plan;
        const with_level0 = try alloc.realloc(plan, plan.len + level0.len);
        plan = with_level0;
        for (level0, plan[ranges.len..]) |range, *entry| entry.* = .{
            .seg_id = range.seg_id,
            .min_doc_key = try alloc.dupe(u8, range.min_doc_key),
            .max_doc_key = try alloc.dupe(u8, range.max_doc_key),
            .class = classifySegmentRange(range.min_doc_key, range.max_doc_key, split_key),
        };
        return plan;
    }

    /// Each level-0 segment's key range, from its bytes.
    fn level0SegmentRangesAlloc(self: *PersistentIndex, alloc: Allocator) ![]SegmentKeyRange {
        var ranges = std.ArrayListUnmanaged(SegmentKeyRange).empty;
        errdefer {
            for (ranges.items) |*range| range.deinit(alloc);
            ranges.deinit(alloc);
        }
        if (!self.keepsDocMap()) return try ranges.toOwnedSlice(alloc);
        var txn = try self.beginReadMainTxn();
        defer txn.abort();
        var cursor = txn.openCursor(.l0) catch |err| switch (err) {
            error.NotFound => return try ranges.toOwnedSlice(alloc),
            else => return err,
        };
        defer cursor.close();
        var entry = try cursor.first();
        while (entry) |item| : (entry = try cursor.next()) {
            if (item.key.len != 8) return error.InvalidLevel0Segment;
            var range = try extractSegmentKeyRange(alloc, item.value);
            range.seg_id = l0SegmentId(std.mem.readInt(u64, item.key[0..8], .big));
            try ranges.append(alloc, range);
        }
        return try ranges.toOwnedSlice(alloc);
    }

    pub fn handoffRightOnlySegmentsToChild(self: *PersistentIndex, dest: *PersistentIndex, split_key: []const u8) !usize {
        var result = try self.handoffRightOnlySegmentsToChildDetailed(dest, split_key, self.alloc, true);
        defer result.deinit(self.alloc);
        return result.transferred_segments;
    }

    pub fn handoffRightOnlySegmentsToChildDetailed(
        self: *PersistentIndex,
        dest: *PersistentIndex,
        split_key: []const u8,
        alloc: Allocator,
        collect_doc_keys: bool,
    ) !SegmentHandoffResult {
        const plan = try self.classifyActiveSegmentsForSplit(alloc, split_key);
        defer {
            for (plan) |*entry| entry.deinit(alloc);
            alloc.free(plan);
        }

        var source_txn = try self.beginReadMainTxn();
        defer source_txn.abort();

        var dest_txn = try dest.beginWriteMainTxn();
        errdefer dest_txn.abort();

        const existing_dest_ids = try dest.loadActiveSegmentIds(&dest_txn, alloc);
        defer alloc.free(existing_dest_ids);
        var existing_dest = std.AutoHashMapUnmanaged(u64, void).empty;
        defer existing_dest.deinit(alloc);
        try existing_dest.ensureTotalCapacity(alloc, @intCast(existing_dest_ids.len + plan.len));
        for (existing_dest_ids) |seg_id| {
            existing_dest.putAssumeCapacity(seg_id, {});
        }

        var replacements = try alloc.alloc(index_mod.ReplacementSegmentData, plan.len);
        defer alloc.free(replacements);
        var replacement_deleted = try alloc.alloc(?roaring.RoaringBitmap, plan.len);
        defer {
            for (replacement_deleted) |*deleted| {
                if (deleted.*) |*bitmap| bitmap.deinit();
            }
            alloc.free(replacement_deleted);
        }
        @memset(replacement_deleted, null);
        var replacements_initialized: usize = 0;
        var writer_published = false;
        defer if (!writer_published) {
            for (replacements[0..replacements_initialized]) |*replacement| {
                replacement.data.deinit(dest.alloc);
                dest.deleteSegmentFile(replacement.id);
            }
        };

        var copied: usize = 0;
        var doc_keys = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (doc_keys.items) |key| alloc.free(key);
            doc_keys.deinit(alloc);
        }
        // A versioned source keeps no per-segment tombstones: they derive
        // from its dead set.
        var source_dead: ?DeadVersions = if (self.versioned) try DeadVersions.load(alloc, &source_txn) else null;
        defer if (source_dead) |*dead| dead.deinit();
        var resolution = VersionResolution.init(dest);
        defer resolution.deinit();
        for (plan) |entry| {
            if (entry.class != .right_only) continue;

            const seg_bytes = try self.readSegmentBytesAlloc(&source_txn, alloc, entry.seg_id);
            defer alloc.free(seg_bytes);

            const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, entry.seg_id));
            const deletion_bytes = if (source_dead != null) null else source_txn.get(.deletions, &seg_key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (source_dead) |*dead| if (!existing_dest.contains(entry.seg_id)) {
                var reader = try segment_mod.SegmentReader.init(alloc, seg_bytes);
                defer reader.deinit();
                replacement_deleted[replacements_initialized] = try derivedDeletionBitmap(alloc, &reader, dead);
            };

            const already_copied = existing_dest.contains(entry.seg_id);
            const doc_count = if (collect_doc_keys or (!already_copied and deletion_bytes != null)) count: {
                var reader = try segment_mod.SegmentReader.init(alloc, seg_bytes);
                defer reader.deinit();
                if (collect_doc_keys) for (0..reader.doc_count) |doc_idx| {
                    const stored = (try reader.storedDoc(@intCast(doc_idx))) orelse continue;
                    try doc_keys.append(alloc, try alloc.dupe(u8, stored.id));
                };
                break :count reader.doc_count;
            } else null;

            if (already_copied) continue;

            if (deletion_bytes) |bytes| {
                const decoded = try roaring.RoaringBitmap.fromPersistedDeletionBytesWithLayout(alloc, bytes, doc_count.?);
                var bitmap = decoded.bitmap;
                defer bitmap.deinit();
                if (dest.resolvesAtTip()) {
                    if (!bitmap.isEmpty()) {
                        replacement_deleted[replacements_initialized] = bitmap;
                        bitmap = roaring.RoaringBitmap.init(alloc);
                    }
                } else if (decoded.legacy) {
                    const canonical = try bitmap.toBytes(alloc);
                    defer alloc.free(canonical);
                    try dest_txn.put(.deletions, &seg_key, canonical);
                } else {
                    try dest_txn.put(.deletions, &seg_key, bytes);
                }
                if (!bitmap.isEmpty()) {
                    replacement_deleted[replacements_initialized] = bitmap;
                    bitmap = roaring.RoaringBitmap.init(alloc);
                }
            }

            replacements[replacements_initialized] = .{
                .id = entry.seg_id,
                .data = try dest.materializeSegmentData(entry.seg_id, seg_bytes),
                .deleted = if (replacement_deleted[replacements_initialized]) |*bitmap| bitmap else null,
            };
            replacements_initialized += 1;

            if (isL0SegmentId(entry.seg_id)) {
                const l0_key = l0Key(entry.seg_id);
                try dest_txn.put(.l0, &l0_key, seg_bytes);
            } else if (dest.segment_files == null) try dest_txn.put(.segments, &seg_key, seg_bytes);
            if (dest.resolvesAtTip()) {
                try resolution.addSegment(seg_bytes, if (replacement_deleted[replacements_initialized - 1]) |*bitmap| bitmap else null);
            } else if (replacement_deleted[replacements_initialized - 1]) |*bitmap| if (source_dead != null) {
                const bytes = try bitmap.toBytes(alloc);
                defer alloc.free(bytes);
                try dest_txn.put(.deletions, &seg_key, bytes);
            };
            if (!isL0SegmentId(entry.seg_id)) {
                try dest.saveSegmentRange(&dest_txn, entry.seg_id, .{
                    .seg_id = entry.seg_id,
                    .min_doc_key = entry.min_doc_key,
                    .max_doc_key = entry.max_doc_key,
                });
                try dest.updateActiveSegments(&dest_txn, entry.seg_id, .add);
            }
            existing_dest.putAssumeCapacity(entry.seg_id, {});
            copied += 1;
        }

        var writer_publication: ?index_mod.IndexWriter.PreparedSegmentReplacement = null;
        defer if (writer_publication) |*publication| publication.abort();
        if (replacements_initialized > 0) {
            writer_publication = try dest.writer.prepareSegmentsManyData(&.{}, replacements[0..replacements_initialized]);
        }
        const owned_doc_keys = try doc_keys.toOwnedSlice(alloc);
        errdefer {
            for (owned_doc_keys) |key| alloc.free(key);
            alloc.free(owned_doc_keys);
        }
        if (dest.resolvesAtTip() and resolution.changes.items.len + resolution.extra_dead.items.len != 0) try resolution.stage(&dest_txn);
        try dest_txn.commit();
        if (writer_publication) |*publication| publication.publish();
        writer_published = true;
        resolution.install();

        return .{
            .transferred_segments = copied,
            .doc_keys = owned_doc_keys,
        };
    }

    pub fn readStoredSegment(self: *PersistentIndex, alloc: Allocator, seg_id: u64) !StoredSegment {
        var txn = try self.beginReadMainTxn();
        defer txn.abort();

        const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
        const segment_bytes = try self.readSegmentBytesAlloc(&txn, alloc, seg_id);
        errdefer alloc.free(segment_bytes);

        // A versioned index keeps no per-segment tombstones: they derive
        // from the dead set.
        if (self.versioned) {
            var dead = try DeadVersions.load(alloc, &txn);
            defer dead.deinit();
            var reader = try segment_mod.SegmentReader.init(alloc, segment_bytes);
            defer reader.deinit();
            var derived = (try derivedDeletionBitmap(alloc, &reader, &dead)) orelse return .{ .seg_id = seg_id, .segment_bytes = segment_bytes, .deletion_bitmap_bytes = null };
            defer derived.deinit();
            return .{ .seg_id = seg_id, .segment_bytes = segment_bytes, .deletion_bitmap_bytes = try derived.toBytes(alloc) };
        }
        const deletion_bitmap_bytes = txn.get(.deletions, &seg_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };

        return .{
            .seg_id = seg_id,
            .segment_bytes = segment_bytes,
            .deletion_bitmap_bytes = if (deletion_bitmap_bytes) |bytes| try alloc.dupe(u8, bytes) else null,
        };
    }

    /// Tombstone a document by external ID and persist the segment deletion bitmap.
    pub fn deleteById(self: *PersistentIndex, doc_id: []const u8) !bool {
        return try self.deleteByIds(&.{doc_id});
    }

    /// Tombstone a batch of external IDs in one segment traversal and one
    /// storage transaction. This preserves all-or-nothing bitmap persistence
    /// without multiplying the scan cost by the number of IDs.
    pub fn deleteByIds(self: *PersistentIndex, doc_ids: []const []const u8) !bool {
        const delete_infos = try self.deleteByIdsTracked(doc_ids);
        defer self.freeDeleteInfos(delete_infos);
        return delete_infos.len != 0;
    }

    pub fn freeDeleteInfos(self: *PersistentIndex, delete_infos: []index_mod.IndexWriter.DeleteInfo) void {
        index_mod.IndexWriter.freeDeleteInfos(self.alloc, delete_infos);
    }

    /// WS4 phase 2: `deleteByIdsTracked`'s own in-memory lookup
    /// (`writer.deleteAllByIdsTracked`), split from its commit. Common case
    /// for a batch of brand-new document keys: no matching postings exist
    /// anywhere yet, so `delete_infos.len == 0` and there is nothing to
    /// write at all -- the caller's inline fast path can proceed with no
    /// `.deletions` mutation. When postings DO exist (an update or delete
    /// of a previously-indexed document), `mutationsAlloc` builds the same
    /// per-segment bitmap mutations `deleteByIdsTracked`'s own commit loop
    /// would have written, for the caller to fold into an externally-owned
    /// native transaction. Exactly one of `installInlineDeleteByIdsTracked`
    /// (mutations committed durably) or `abortInlineDeleteByIdsTracked`
    /// (they did not, or the caller fell back to another path) must run
    /// exactly once -- mirrors `deleteByIdsTracked`'s own persisted/
    /// rollback split.
    pub const PreparedDeleteByIds = struct {
        delete_infos: []index_mod.IndexWriter.DeleteInfo,
        seg_keys: [][8]u8,

        pub fn isEmpty(self: *const PreparedDeleteByIds) bool {
            return self.delete_infos.len == 0;
        }

        pub fn mutationsAlloc(self: *const PreparedDeleteByIds, alloc: Allocator) ![]native_catalog_backend.Mutation {
            const out = try alloc.alloc(native_catalog_backend.Mutation, self.delete_infos.len);
            for (self.delete_infos, self.seg_keys, out) |info, *seg_key, *mutation| {
                mutation.* = .{ .namespace = "deletions", .key = seg_key, .value = info.bitmap_bytes };
            }
            return out;
        }
    };

    pub fn prepareInlineDeleteByIdsTracked(self: *PersistentIndex, alloc: Allocator, doc_ids: []const []const u8) !PreparedDeleteByIds {
        if (self.main_backend != .native_catalog) return error.NotNativeCatalogBackend;
        if (doc_ids.len == 0) return .{ .delete_infos = &.{}, .seg_keys = &.{} };
        self.lockStorage();
        defer self.unlockStorage();
        const delete_infos = try self.writer.deleteAllByIdsTracked(self.alloc, doc_ids);
        errdefer index_mod.IndexWriter.freeDeleteInfos(self.alloc, delete_infos);
        if (delete_infos.len == 0) return .{ .delete_infos = delete_infos, .seg_keys = &.{} };
        const seg_keys = try alloc.alloc([8]u8, delete_infos.len);
        for (delete_infos, seg_keys) |info, *seg_key| seg_key.* = std.mem.toBytes(std.mem.nativeToBig(u64, info.seg_id));
        return .{ .delete_infos = delete_infos, .seg_keys = seg_keys };
    }

    /// Runs only after `prepared`'s mutations are already durable in an
    /// externally-owned transaction's commit: the in-memory writer
    /// tracking state was already updated synchronously by
    /// `deleteAllByIdsTracked` inside `prepareInlineDeleteByIdsTracked`, so
    /// there is nothing left to "install" -- just release the bookkeeping.
    pub fn installInlineDeleteByIdsTracked(self: *PersistentIndex, alloc: Allocator, prepared: *PreparedDeleteByIds) void {
        if (prepared.seg_keys.len > 0) alloc.free(prepared.seg_keys);
        index_mod.IndexWriter.freeDeleteInfos(self.alloc, prepared.delete_infos);
        prepared.* = undefined;
    }

    /// The mutations were never committed (or the caller fell back to
    /// another path before reaching a commit at all): undo the in-memory
    /// writer tracking change `deleteAllByIdsTracked` already made.
    pub fn abortInlineDeleteByIdsTracked(self: *PersistentIndex, alloc: Allocator, prepared: *PreparedDeleteByIds) void {
        self.writer.rollbackDeleteInfos(prepared.delete_infos);
        if (prepared.seg_keys.len > 0) alloc.free(prepared.seg_keys);
        index_mod.IndexWriter.freeDeleteInfos(self.alloc, prepared.delete_infos);
        prepared.* = undefined;
    }

    /// Tombstone a batch and return the exact newly-deleted local document IDs
    /// after their bitmap transaction commits. Merge publication uses this
    /// committed delta directly, avoiding a scan of historical tombstones.
    /// The caller owns the returned delete infos and must release them with
    /// `freeDeleteInfos` on this index.
    pub fn deleteByIdsTracked(self: *PersistentIndex, doc_ids: []const []const u8) ![]index_mod.IndexWriter.DeleteInfo {
        if (doc_ids.len == 0) return try self.alloc.alloc(index_mod.IndexWriter.DeleteInfo, 0);
        // A versioned delete carries its version: `deleteVersioned`.
        if (self.resolvesAtTip()) return error.MissingDocVersion;
        self.lockStorage();
        defer self.unlockStorage();

        const delete_infos = try self.writer.deleteAllByIdsTracked(self.alloc, doc_ids);
        errdefer index_mod.IndexWriter.freeDeleteInfos(self.alloc, delete_infos);
        if (delete_infos.len == 0) return delete_infos;
        var persisted = false;
        defer if (!persisted) self.writer.rollbackDeleteInfos(delete_infos);

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();

        for (delete_infos) |delete_info| {
            const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, delete_info.seg_id));
            try txn.put(.deletions, &seg_key, delete_info.bitmap_bytes);
        }
        try txn.commit();
        persisted = true;
        return delete_infos;
    }

    /// A versioned index's deletes: `keys[i]` deleted by the write at
    /// `versions[i]` (`DocVersion.of`), or of whatever is current when
    /// `versions` is empty, decided at the commit's tip, last writer wins,
    /// and applied in memory once durable.
    pub fn deleteVersioned(self: *PersistentIndex, keys: []const []const u8, versions: []const u64) !void {
        return self.deleteVersionedWithWithdrawals(keys, versions, &.{});
    }

    pub fn deleteVersionedWithWithdrawals(self: *PersistentIndex, keys: []const []const u8, versions: []const u64, withdrawals: []const VersionedChange) !void {
        if (versions.len != 0 and keys.len != versions.len) return error.InvalidDocVersion;
        if (keys.len == 0 and withdrawals.len == 0) return;
        if (!self.resolvesAtTip()) return error.NotVersioned;
        self.lockStorage();
        defer self.unlockStorage();
        var resolution = VersionResolution.init(self);
        defer resolution.deinit();
        try resolution.addWithdrawals(withdrawals);
        for (keys, 0..) |key, i| {
            if (versions.len == 0) {
                const a = resolution.arena.allocator();
                try resolution.changes.append(a, .{ .key = try a.dupe(u8, key), .version = DocVersion.current_deletion });
            } else try resolution.addDelete(key, versions[i]);
        }
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        try resolution.stage(&txn);
        try txn.commit();
        resolution.install();
    }

    /// Atomically replace old segments with a newly merged segment.
    pub fn replaceSegments(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes: []const u8) !void {
        self.lockStorage();
        defer self.unlockStorage();

        const new_seg_id = try self.reserveSegmentId();
        _ = try self.replaceSegmentsWithReservedId(old_seg_ids, new_seg_id, segment_bytes, false);
    }

    /// Like replaceSegments(), but takes ownership of segment_bytes.
    pub fn replaceSegmentsOwned(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes: []u8) !void {
        defer self.alloc.free(segment_bytes);
        self.lockStorage();
        defer self.unlockStorage();

        const new_seg_id = try self.reserveSegmentId();
        _ = try self.replaceSegmentsWithReservedId(old_seg_ids, new_seg_id, segment_bytes, false);
    }

    /// Like replaceSegments, but skips the merge if the planned source segment
    /// IDs are no longer all active. Merge schedulers use this after building
    /// against a retained snapshot while concurrent writes may have advanced.
    pub fn replaceSegmentsIfActive(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes: []const u8) !bool {
        if (old_seg_ids.len == 0) return false;
        self.lockStorage();
        defer self.unlockStorage();

        const new_seg_id = try self.reserveSegmentId();
        return try self.replaceSegmentsWithReservedId(old_seg_ids, new_seg_id, segment_bytes, true);
    }

    /// Like replaceSegmentsIfActive(), but consumes segment_bytes regardless of
    /// whether the merge is applied.
    pub fn replaceSegmentsIfActiveOwned(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes: []u8) !bool {
        defer self.alloc.free(segment_bytes);
        if (old_seg_ids.len == 0) return false;
        self.lockStorage();
        defer self.unlockStorage();

        const new_seg_id = try self.reserveSegmentId();
        return try self.replaceSegmentsWithReservedId(old_seg_ids, new_seg_id, segment_bytes, true);
    }

    /// Atomically replace old segments with zero or more newly merged segments.
    /// Consumes segment_bytes_list and every segment buffer regardless of
    /// whether the replacement is applied.
    pub fn replaceSegmentsIfActiveManyOwned(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes_list: [][]u8) !bool {
        return try self.replaceSegmentsIfActiveManyOwnedWithDeletes(old_seg_ids, segment_bytes_list, null);
    }

    /// Publish merged heap-backed segments while atomically carrying forward
    /// tombstones that arrived after the merge task froze its source view.
    pub fn replaceSegmentsIfActiveManyOwnedWithDeletes(
        self: *PersistentIndex,
        old_seg_ids: []const u64,
        segment_bytes_list: [][]u8,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
    ) !bool {
        return try self.replaceSegmentsIfActiveManyOwnedWithDeletesAndScratch(
            self.alloc,
            old_seg_ids,
            segment_bytes_list,
            replacement_deleted,
        );
    }

    pub const TestMergeCommit = struct {
        fail: bool = false,
        entered: std.Io.Event = .unset,
        resume_commit: std.Io.Event = .unset,
    };
    pub threadlocal var test_merge_commit: if (builtin.is_test) ?*TestMergeCommit else void = if (builtin.is_test) null else {};

    fn pauseMergeCommitForTest() !void {
        if (builtin.is_test) {
            if (test_merge_commit) |pause| {
                if (pause.fail) return error.PersistentDescriptorAdmissionExhausted;
                pause.entered.set(std.testing.io);
                pause.resume_commit.waitUncancelable(std.testing.io);
            }
        }
    }

    /// Heap-backed merge publication with caller-budgeted transient staging.
    /// `scratch_alloc` owns the consumed input list and its segment buffers as
    /// well as arrays and serialized tombstones that die before return. The
    /// durable segment copy and published snapshot use the persistent allocator.
    // Passed explicitly across storage calls so a yielding transaction
    // cannot charge a different task on the same worker.
    pub const MergePublicationProfile = struct {
        last_ns: u64,
        validation_ns: u64 = 0,
        storage_wait_ns: u64 = 0,
        materialize_ns: u64 = 0,
        txn_open_validate_ns: u64 = 0,
        prepare_writer_ns: u64 = 0,
        metadata_ns: u64 = 0,
        commit_ns: u64 = 0,
        swap_ns: u64 = 0,
        rejoin_ns: u64 = 0,

        fn mark(self: *@This(), field: *u64) void {
            const now = platform_time.monotonicNs();
            field.* = now -| self.last_ns;
            self.last_ns = now;
        }
    };

    pub fn replaceSegmentsIfActiveManyOwnedWithDeletesAndScratch(
        self: *PersistentIndex,
        scratch_alloc: Allocator,
        old_seg_ids: []const u64,
        segment_bytes_list: [][]u8,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
    ) !bool {
        return self.replaceSegmentsIfActiveManyOwnedWithDeletesAndScratchProfiled(scratch_alloc, old_seg_ids, segment_bytes_list, replacement_deleted, null, null);
    }

    /// The task allocator forwards directly to backing. On return the
    /// task must discharge every transferred byte, including on rollback.
    pub const MergeTransfer = struct {
        backing: Allocator,
        consumed: usize = 0,
    };

    pub fn replaceSegmentsIfActiveManyOwnedWithDeletesAndScratchProfiled(
        self: *PersistentIndex,
        scratch_alloc: Allocator,
        old_seg_ids: []const u64,
        segment_bytes_list: [][]u8,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
        transfer: ?*MergeTransfer,
        profile: ?*MergePublicationProfile,
    ) !bool {
        if (old_seg_ids.len == 0) {
            freeOwnedSegmentList(scratch_alloc, segment_bytes_list);
            return false;
        }
        if (segment_bytes_list.len == 0) {
            return try self.removeSegmentsIfActive(old_seg_ids);
        }
        if (replacement_deleted) |deleted| {
            if (deleted.len != segment_bytes_list.len) {
                freeOwnedSegmentList(scratch_alloc, segment_bytes_list);
                return error.InvalidDeletionSnapshot;
            }
        }
        if (profile) |t| t.mark(&t.validation_ns);
        self.lockStorage();
        if (profile) |t| t.mark(&t.storage_wait_ns);
        defer self.unlockStorage();

        const new_seg_ids = self.reserveSegmentIds(scratch_alloc, segment_bytes_list.len) catch |err| {
            freeOwnedSegmentList(scratch_alloc, segment_bytes_list);
            return err;
        };
        defer scratch_alloc.free(new_seg_ids);
        return try self.replaceSegmentsWithReservedIdsOwned(
            scratch_alloc,
            old_seg_ids,
            new_seg_ids,
            segment_bytes_list,
            replacement_deleted,
            transfer,
            profile,
            true,
        );
    }

    pub fn prepareMergedSegmentToFile(self: *PersistentIndex, snap: *const index_mod.IndexSnapshot, segment_indices: []const usize) ![]PreparedMergeSegment {
        return try self.prepareMergedSegmentToFileWithAllocator(self.alloc, snap, segment_indices);
    }

    /// File-backed merge with an explicit allocator for task-local working
    /// state. The returned prepared list retains `work_alloc` for its key-range
    /// metadata and must be published or discarded before that allocator dies.
    pub fn prepareMergedSegmentToFileWithAllocator(
        self: *PersistentIndex,
        work_alloc: Allocator,
        snap: *const index_mod.IndexSnapshot,
        segment_indices: []const usize,
    ) ![]PreparedMergeSegment {
        return try self.prepareMergedSegmentToFileWithAllocatorAndDeletes(work_alloc, snap, segment_indices, null);
    }

    /// Prepare a file-backed merge against an immutable, task-owned deletion
    /// view. The optional slice is aligned with `segment_indices`; callers may
    /// therefore release their mutation lock while segment bytes are merged.
    pub fn prepareMergedSegmentToFileWithAllocatorAndDeletes(
        self: *PersistentIndex,
        work_alloc: Allocator,
        snap: *const index_mod.IndexSnapshot,
        segment_indices: []const usize,
        deleted_docs: ?[]const ?roaring.RoaringBitmap,
    ) ![]PreparedMergeSegment {
        return try self.prepareMergedSegmentToFileWithAllocatorsAndDeletes(
            work_alloc,
            work_alloc,
            snap,
            segment_indices,
            deleted_docs,
        );
    }

    /// Variant for callers whose transient accounting allocator is scoped to
    /// the build call. Retained result metadata uses `staging_alloc`, which
    /// must remain alive until publication or discard.
    pub fn prepareMergedSegmentToFileWithAllocatorsAndDeletes(
        self: *PersistentIndex,
        work_alloc: Allocator,
        staging_alloc: Allocator,
        snap: *const index_mod.IndexSnapshot,
        segment_indices: []const usize,
        deleted_docs: ?[]const ?roaring.RoaringBitmap,
    ) ![]PreparedMergeSegment {
        return self.prepareMergedSegmentToFileWithSourceMap(work_alloc, staging_alloc, snap, segment_indices, deleted_docs, null);
    }

    pub fn prepareMergedSegmentToFileWithSourceMap(
        self: *PersistentIndex,
        work_alloc: Allocator,
        staging_alloc: Allocator,
        snap: *const index_mod.IndexSnapshot,
        segment_indices: []const usize,
        deleted_docs: ?[]const ?roaring.RoaringBitmap,
        source_map: ?*segment_mod.MergeSourceMap,
    ) ![]PreparedMergeSegment {
        return self.prepareMergedSegmentToFileWithOptions(work_alloc, staging_alloc, snap, segment_indices, .{
            .deleted_docs = deleted_docs,
            .source_map = source_map,
        });
    }

    pub const FileMergeOptions = struct {
        deleted_docs: ?[]const ?roaring.RoaringBitmap = null,
        source_map: ?*segment_mod.MergeSourceMap = null,
        cancellation: CancellationToken = .none,
    };

    pub fn prepareMergedSegmentToFileWithOptions(
        self: *PersistentIndex,
        work_alloc: Allocator,
        staging_alloc: Allocator,
        snap: *const index_mod.IndexSnapshot,
        segment_indices: []const usize,
        options: FileMergeOptions,
    ) ![]PreparedMergeSegment {
        const deleted_docs = options.deleted_docs;
        const source_map = options.source_map;
        if (segment_indices.len == 0) return error.NoSegments;
        if (deleted_docs) |frozen| {
            if (frozen.len != segment_indices.len) return error.InvalidDeletionSnapshot;
        }
        const store = &(self.segment_files orelse return error.Unsupported);
        if (!self.supportsFileBackedSegmentArtifacts()) return error.Unsupported;
        var publication_admission: ?NativeSegmentPublicationAdmission = if (store.protection != null) null else if (store.storage_owner) |owner|
            try NativeSegmentPublicationAdmission.init(owner)
        else
            null;
        defer if (publication_admission) |*admission| admission.deinit();

        const new_seg_id = try self.reserveSegmentId();
        errdefer self.deleteSegmentFile(new_seg_id);

        var inputs = try work_alloc.alloc(segment_mod.MergeInput, segment_indices.len);
        defer work_alloc.free(inputs);
        const owned_deleted_docs = try work_alloc.alloc(
            ?roaring.RoaringBitmap,
            if (deleted_docs == null) segment_indices.len else 0,
        );
        defer {
            for (owned_deleted_docs) |*maybe_deleted| {
                if (maybe_deleted.*) |*deleted| deleted.deinit();
            }
            work_alloc.free(owned_deleted_docs);
        }
        if (owned_deleted_docs.len > 0) @memset(owned_deleted_docs, null);
        for (segment_indices, 0..) |seg_idx, i| {
            const seg = &snap.segments[seg_idx];
            if (deleted_docs == null) owned_deleted_docs[i] = try seg.cloneDeleted(work_alloc);
            inputs[i] = .{
                .reader = seg.reader.encoded(),
                .deleted = if (deleted_docs) |frozen| frozen[i] else owned_deleted_docs[i],
            };
        }
        const index_sort = try segment_mod.commonIndexSortForMergeInputsAlloc(work_alloc, inputs);
        defer segment_mod.freeIndexSortFields(work_alloc, index_sort);

        const path = try store.pathAlloc(new_seg_id);
        defer store.allocator.free(path);

        var writer = if (publication_admission) |*admission|
            try admission.beginAtomicWrite(work_alloc, path)
        else
            try store.beginWrite(work_alloc, path, new_seg_id);
        var writer_active = true;
        errdefer if (writer_active) writer.abort();

        if (writer.vtable.finish_source != null or writer.vtable.finish_mapped != null) writer.setCacheIntent(.cold_sequential);
        var sink_adapter = AtomicSegmentSink.init(work_alloc, &writer);
        defer sink_adapter.deinit();
        var sink = sink_adapter.sink();
        try segment_mod.writeMergedSegmentToSinkWithOptions(work_alloc, &sink, inputs, .{
            .index_sort = index_sort,
            .source_map = source_map,
            .cancellation = options.cancellation,
            .scratch = self.mergeScratch(),
        });
        if (source_map) |map| try map.finishOutput(blk: {
            var live: u32 = 0;
            for (inputs) |input| {
                live += input.reader.doc_count - if (input.deleted) |deleted| @as(u32, @intCast(deleted.cardinality())) else @as(u32, 0);
            }
            break :blk live;
        });
        try sink_adapter.flush();

        writer_active = false;
        var data: ?index_mod.SegmentData = if (writer.vtable.finish_source != null)
            .fromNative(try writer.finishSource())
        else if (writer.vtable.finish_mapped != null)
            .fromMappedArtifact(try writer.finishMapped())
        else blk: {
            try writer.finish();
            break :blk if (publication_admission) |*admission|
                .fromMapped(try admission.mapFile(path))
            else
                try store.openPublishedSource(path, new_seg_id);
        };
        errdefer if (data) |*segment_data| segment_data.deinit(self.alloc);

        var key_range = try extractSegmentDataKeyRange(staging_alloc, data.?);
        errdefer key_range.deinit(staging_alloc);
        key_range.seg_id = new_seg_id;

        const prepared = try staging_alloc.alloc(PreparedMergeSegment, 1);
        errdefer staging_alloc.free(prepared);
        prepared[0] = .{
            .id = new_seg_id,
            .data = data.?,
            .key_range = key_range,
            .staging_alloc = staging_alloc,
        };
        data = null;
        return prepared;
    }

    pub fn replaceSegmentsIfActiveManyPrepared(self: *PersistentIndex, old_seg_ids: []const u64, prepared_segments: []PreparedMergeSegment) !bool {
        return try self.replaceSegmentsIfActiveManyPreparedWithDeletes(old_seg_ids, prepared_segments, null);
    }

    /// Publish prepared file-backed segments and their deletion bitmaps in the
    /// same durable transaction and volatile snapshot replacement.
    pub fn replaceSegmentsIfActiveManyPreparedWithDeletes(
        self: *PersistentIndex,
        old_seg_ids: []const u64,
        prepared_segments: []PreparedMergeSegment,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
    ) !bool {
        return try self.replaceSegmentsIfActiveManyPreparedWithDeletesAndScratch(
            self.alloc,
            old_seg_ids,
            prepared_segments,
            replacement_deleted,
        );
    }

    /// File-backed merge publication with caller-budgeted transient staging.
    pub fn replaceSegmentsIfActiveManyPreparedWithDeletesAndScratch(
        self: *PersistentIndex,
        scratch_alloc: Allocator,
        old_seg_ids: []const u64,
        prepared_segments: []PreparedMergeSegment,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
    ) !bool {
        return self.replaceSegmentsIfActiveManyPreparedWithDeletesAndScratchProfiled(scratch_alloc, old_seg_ids, prepared_segments, replacement_deleted, null);
    }

    pub fn replaceSegmentsIfActiveManyPreparedWithDeletesAndScratchProfiled(
        self: *PersistentIndex,
        scratch_alloc: Allocator,
        old_seg_ids: []const u64,
        prepared_segments: []PreparedMergeSegment,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
        profile: ?*MergePublicationProfile,
    ) !bool {
        if (old_seg_ids.len == 0) {
            self.discardPreparedMergeSegments(prepared_segments);
            return false;
        }
        if (prepared_segments.len == 0) {
            return try self.removeSegmentsIfActive(old_seg_ids);
        }
        if (replacement_deleted) |deleted| {
            if (deleted.len != prepared_segments.len) {
                self.discardPreparedMergeSegments(prepared_segments);
                return error.InvalidDeletionSnapshot;
            }
        }

        if (profile) |t| t.mark(&t.validation_ns);
        self.lockStorage();
        if (profile) |t| t.mark(&t.storage_wait_ns);
        defer self.unlockStorage();

        const staging_alloc = prepared_segments[0].staging_alloc;
        var published_to_writer = false;
        defer {
            if (!published_to_writer) {
                for (prepared_segments) |*segment| {
                    const id = segment.id;
                    segment.deinit(self.alloc);
                    self.deleteSegmentFile(id);
                }
            } else {
                for (prepared_segments) |*segment| {
                    segment.key_range.deinit(segment.staging_alloc);
                }
            }
            staging_alloc.free(prepared_segments);
        }

        const replacements = try scratch_alloc.alloc(index_mod.ReplacementSegmentData, prepared_segments.len);
        defer scratch_alloc.free(replacements);
        for (prepared_segments, 0..) |*segment, i| {
            replacements[i] = .{
                .id = segment.id,
                .data = segment.data,
                .deleted = if (replacement_deleted) |deleted|
                    if (deleted[i]) |*bitmap| bitmap else null
                else
                    null,
            };
        }

        if (profile) |t| t.mark(&t.materialize_ns);
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Same as `replaceSegmentsWithReservedId`: the pre-merge
        // segments stay active until this commits, so a lost merge is
        // redone after a crash and never needs its own durable sync.
        txn.setDurable(false);
        var resolution: ?MergeResolution = if (self.resolvesAtTip()) .init(self, old_seg_ids) else null;
        defer if (resolution) |*r| r.deinit();
        if (resolution) |*r| try r.stage(&txn);

        if (resolution == null) {
            const active_ids = try self.loadActiveSegmentIds(&txn, scratch_alloc);
            defer scratch_alloc.free(active_ids);
            for (old_seg_ids) |old_id| {
                if (!try inputSegmentActive(&txn, active_ids, old_id)) {
                    txn.abort();
                    return false;
                }
            }
        }

        if (profile) |t| t.mark(&t.txn_open_validate_ns);
        var writer_publication = try self.writer.prepareSegmentsManyDataWithScratch(scratch_alloc, old_seg_ids, replacements);
        if (profile) |t| t.mark(&t.prepare_writer_ns);
        defer writer_publication.abort();

        for (old_seg_ids) |old_id| {
            const old_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, old_id));
            try self.updateActiveSegments(&txn, old_id, .remove);
            txn.delete(.segments, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, old_id);
        }

        if (resolution) |*r| try r.addPublication(&writer_publication);
        for (prepared_segments, 0..) |*segment, i| {
            try self.saveSegmentRangeWithAllocator(scratch_alloc, &txn, segment.id, segment.key_range);
            try self.updateActiveSegments(&txn, segment.id, .add);
            if (resolution != null) continue;
            if (replacement_deleted) |deleted| {
                if (deleted[i]) |*bitmap| {
                    if (!bitmap.isEmpty()) {
                        const bitmap_bytes = try bitmap.toBytes(scratch_alloc);
                        defer scratch_alloc.free(bitmap_bytes);
                        const segment_key = std.mem.toBytes(std.mem.nativeToBig(u64, segment.id));
                        try txn.put(.deletions, &segment_key, bitmap_bytes);
                    }
                }
            }
        }
        if (profile) |t| t.mark(&t.metadata_ns);
        if (builtin.is_test) try pauseMergeCommitForTest();
        try txn.commit();

        if (profile) |t| t.mark(&t.commit_ns);
        writer_publication.publish();
        if (resolution) |*r| r.install();
        if (profile) |t| t.mark(&t.swap_ns);
        published_to_writer = true;
        return true;
    }

    pub fn discardPreparedMergeSegments(self: *PersistentIndex, prepared_segments: []PreparedMergeSegment) void {
        if (prepared_segments.len == 0) return;
        const staging_alloc = prepared_segments[0].staging_alloc;
        for (prepared_segments) |*segment| {
            const id = segment.id;
            segment.deinit(self.alloc);
            self.deleteSegmentFile(id);
        }
        staging_alloc.free(prepared_segments);
    }

    pub fn removeSegmentsIfActive(self: *PersistentIndex, old_seg_ids: []const u64) !bool {
        if (old_seg_ids.len == 0) return false;
        self.lockStorage();
        defer self.unlockStorage();

        if (!try self.allSegmentsActive(old_seg_ids)) return false;
        try self.removeSegmentsLocked(old_seg_ids);
        return true;
    }

    fn allSegmentsActive(self: *PersistentIndex, old_seg_ids: []const u64) !bool {
        var txn = try self.beginReadMainTxn();
        defer txn.abort();
        const active_ids = try self.loadActiveSegmentIds(&txn, self.alloc);
        defer self.alloc.free(active_ids);
        for (old_seg_ids) |old_id| {
            if (!try inputSegmentActive(&txn, active_ids, old_id)) return false;
        }
        return true;
    }

    fn reserveSegmentId(self: *PersistentIndex) !u64 {
        return try self.reserveSegmentIdRange(1);
    }

    fn reserveSegmentIds(self: *PersistentIndex, alloc: Allocator, count: usize) ![]u64 {
        const seg_ids = try alloc.alloc(u64, count);
        errdefer alloc.free(seg_ids);
        const first = try self.reserveSegmentIdRange(count);
        for (seg_ids, 0..) |*seg_id, i| seg_id.* = first + i;
        return seg_ids;
    }

    fn materializeSegmentData(self: *PersistentIndex, seg_id: u64, segment_bytes: []const u8) !index_mod.SegmentData {
        if (comptime @import("builtin").os.tag != .freestanding) {
            if (self.segment_files) |*store| {
                return try store.publish(seg_id, segment_bytes);
            }
        }
        return index_mod.SegmentData.fromOwnedHeap(try self.alloc.dupe(u8, segment_bytes));
    }

    fn readSegmentBytesAlloc(self: *PersistentIndex, txn: *MainTxn, alloc: Allocator, seg_id: u64) ![]u8 {
        if (isL0SegmentId(seg_id)) {
            const key = l0Key(seg_id);
            return try alloc.dupe(u8, try txn.get(.l0, &key));
        }
        const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
        if (txn.get(.segments, &seg_key)) |segment_bytes| {
            return try alloc.dupe(u8, segment_bytes);
        } else |err| switch (err) {
            error.NotFound => {},
            else => return err,
        }

        const store = self.segment_files orelse return error.NotFound;
        if (comptime builtin.os.tag == .freestanding) return error.NotFound;

        const segment_path = try store.pathAlloc(seg_id);
        defer store.allocator.free(segment_path);

        if (store.protection) |*scope| {
            var source = try protected_text.open(alloc, store.storage, segment_path, scope, seg_id);
            defer source.close();
            const bytes = try alloc.alloc(u8, std.math.cast(usize, source.len()) orelse return error.FileTooBig);
            errdefer alloc.free(bytes);
            try source.readInto(0, bytes);
            return bytes;
        }
        return store.storage.readFileAlloc(
            alloc,
            segment_path,
            std.math.maxInt(usize),
        ) catch |file_err| switch (file_err) {
            error.FileNotFound => error.NotFound,
            else => file_err,
        };
    }

    fn deleteSegmentFile(self: *PersistentIndex, seg_id: u64) void {
        if (self.segment_files) |*store| store.delete(seg_id);
    }

    fn pruneActiveSegmentsMissingRangesOrDataLocked(self: *PersistentIndex, log_path: []const u8) !void {
        const ranges = self.activeSegmentRangesRepairing(self.alloc, true, true) catch |err| switch (err) {
            error.StaleActiveSegments => return error.NotFound,
            else => return err,
        };
        defer {
            for (ranges) |*range| range.deinit(self.alloc);
            self.alloc.free(ranges);
        }
        _ = log_path;
    }

    fn pruneMissingActiveSegments(self: *PersistentIndex, stale_seg_ids: []const u64) !void {
        self.lockStorage();
        defer self.unlockStorage();
        try self.pruneMissingActiveSegmentsLocked(stale_seg_ids);
    }

    fn pruneMissingActiveSegmentsLocked(self: *PersistentIndex, stale_seg_ids: []const u64) !void {
        if (stale_seg_ids.len == 0) return;

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Self-healing repair of a stale catalog reference (open/replay
        // recovery, or a missing range/data discovery during a read), never
        // a synchronous client ack: safe to redo from the same discovery on
        // the next open or read, so this rides along on the next real
        // durable boundary instead of its own sync. See MainTxn.setDurable
        // and replaceSegmentsWithReservedId's identical comment.
        txn.setDurable(false);

        for (stale_seg_ids) |seg_id| {
            const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
            try self.updateActiveSegments(&txn, seg_id, .remove);
            txn.delete(.segments, &seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, seg_id);
        }

        try txn.commit();
    }

    fn replaceSegmentsWithReservedId(self: *PersistentIndex, old_seg_ids: []const u64, new_seg_id: u64, segment_bytes: []const u8, require_active: bool) !bool {
        var key_range = try extractSegmentKeyRange(self.alloc, segment_bytes);
        defer key_range.deinit(self.alloc);

        var segment_data: ?index_mod.SegmentData = if (self.segment_files != null) try self.materializeSegmentData(new_seg_id, segment_bytes) else null;
        errdefer {
            if (segment_data) |*data| data.deinit(self.alloc);
            self.deleteSegmentFile(new_seg_id);
        }

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Merge/compaction: safe to redo after a crash (the pre-merge
        // segments stay active until this commits), so this never needs its
        // own durable sync -- it rides along on the next real durable
        // boundary. See MainTxn.setDurable.
        txn.setDurable(false);

        if (require_active) {
            const active_ids = try self.loadActiveSegmentIds(&txn, self.alloc);
            defer self.alloc.free(active_ids);
            for (old_seg_ids) |old_id| {
                if (!try inputSegmentActive(&txn, active_ids, old_id)) {
                    txn.abort();
                    if (segment_data) |*data| data.deinit(self.alloc);
                    self.deleteSegmentFile(new_seg_id);
                    return false;
                }
            }
        }

        var resolution: ?MergeResolution = if (self.resolvesAtTip()) .init(self, old_seg_ids) else null;
        defer if (resolution) |*r| r.deinit();
        if (resolution) |*r| try r.stage(&txn);

        if (self.segment_files == null) {
            segment_data = try txn.putInlineSegment(new_seg_id, segment_bytes) orelse try self.materializeSegmentData(new_seg_id, segment_bytes);
        }
        var replacement = [_]index_mod.ReplacementSegmentData{.{
            .id = new_seg_id,
            .data = segment_data.?,
        }};
        var writer_publication = try self.writer.prepareSegmentsManyData(old_seg_ids, &replacement);
        defer writer_publication.abort();

        for (old_seg_ids) |old_id| {
            const old_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, old_id));
            try self.updateActiveSegments(&txn, old_id, .remove);
            txn.delete(.segments, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, old_id);
        }

        try self.saveSegmentRange(&txn, new_seg_id, key_range);
        try self.updateActiveSegments(&txn, new_seg_id, .add);
        // After the inputs' tombstone records are removed above.
        if (resolution) |*r| try r.addPublication(&writer_publication);
        try txn.commit();

        writer_publication.publish();
        if (resolution) |*r| r.install();
        segment_data = null;
        return true;
    }

    fn replaceSegmentsCatalogOnlyForTest(self: *PersistentIndex, old_seg_ids: []const u64, segment_bytes: []const u8) !void {
        if (!builtin.is_test) return error.Unsupported;

        const new_seg_id = try self.reserveSegmentId();
        var key_range = try extractSegmentKeyRange(self.alloc, segment_bytes);
        defer key_range.deinit(self.alloc);

        var segment_data: ?index_mod.SegmentData = try self.materializeSegmentData(new_seg_id, segment_bytes);
        defer if (segment_data) |*data| data.deinit(self.alloc);
        errdefer self.deleteSegmentFile(new_seg_id);

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();

        const new_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, new_seg_id));
        if (self.segment_files == null) try txn.put(.segments, &new_seg_key, segment_bytes);

        for (old_seg_ids) |old_id| {
            const old_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, old_id));
            try self.updateActiveSegments(&txn, old_id, .remove);
            txn.delete(.segments, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, old_id);
        }

        try self.saveSegmentRange(&txn, new_seg_id, key_range);
        try self.updateActiveSegments(&txn, new_seg_id, .add);
        try txn.commit();

        // Simulates a process crash after durable catalog publish but before
        // the volatile IndexWriter snapshot observes the replacement.
        segment_data.?.deinit(self.alloc);
        segment_data = null;
    }

    fn replaceSegmentsWithReservedIdsOwned(
        self: *PersistentIndex,
        scratch_alloc: Allocator,
        old_seg_ids: []const u64,
        new_seg_ids: []const u64,
        segment_bytes_list: [][]u8,
        replacement_deleted: ?[]const ?roaring.RoaringBitmap,
        transfer: ?*MergeTransfer,
        profile: ?*MergePublicationProfile,
        require_active: bool,
    ) !bool {
        std.debug.assert(new_seg_ids.len == segment_bytes_list.len);
        defer freeOwnedSegmentList(scratch_alloc, segment_bytes_list);
        if (replacement_deleted) |deleted| {
            if (deleted.len != segment_bytes_list.len) return error.InvalidDeletionSnapshot;
        }

        var key_ranges = try scratch_alloc.alloc(SegmentKeyRange, segment_bytes_list.len);
        var key_ranges_initialized: usize = 0;
        defer {
            for (key_ranges[0..key_ranges_initialized]) |*range| range.deinit(scratch_alloc);
            scratch_alloc.free(key_ranges);
        }

        var replacements = try scratch_alloc.alloc(index_mod.ReplacementSegmentData, segment_bytes_list.len);
        var replacements_initialized: usize = 0;
        var published_to_writer = false;
        defer {
            if (!published_to_writer) {
                for (replacements[0..replacements_initialized]) |*replacement| {
                    replacement.data.deinit(self.alloc);
                    self.deleteSegmentFile(replacement.id);
                }
            }
            scratch_alloc.free(replacements);
        }

        for (segment_bytes_list, 0..) |segment_bytes, i| {
            key_ranges[i] = try extractSegmentKeyRange(scratch_alloc, segment_bytes);
            key_ranges[i].seg_id = new_seg_ids[i];
            key_ranges_initialized += 1;

            // File publication must precede the metadata transaction. For
            // inline output wait until the catalog owns the bytes, so the
            // merge never needs a third segment-sized allocation.
            replacements[i] = .{
                .id = new_seg_ids[i],
                .data = undefined,
                .deleted = if (replacement_deleted) |deleted|
                    if (deleted[i]) |*bitmap| bitmap else null
                else
                    null,
            };
            if (self.segment_files == null) continue;
            replacements[i].data = try self.materializeSegmentData(new_seg_ids[i], segment_bytes);
            replacements_initialized += 1;
            scratch_alloc.free(segment_bytes);
            segment_bytes_list[i] = &.{};
        }

        if (profile) |t| t.mark(&t.materialize_ns);
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Multi-segment merge/compaction publication: the same "safe to
        // redo after a crash" reasoning as the single-segment
        // replaceSegmentsWithReservedId above (the pre-merge segments
        // stay active until this commits), so this never needs its own
        // durable sync either. See MainTxn.setDurable.
        txn.setDurable(false);
        var resolution: ?MergeResolution = if (self.resolvesAtTip()) .init(self, old_seg_ids) else null;
        defer if (resolution) |*r| r.deinit();
        if (resolution) |*r| try r.stage(&txn);

        // A resolving merge checks its inputs at the tip; this process's
        // mirror may not hold another process's level-0 records or markers.
        if (require_active and resolution == null) {
            const active_ids = try self.loadActiveSegmentIds(&txn, scratch_alloc);
            defer scratch_alloc.free(active_ids);
            for (old_seg_ids) |old_id| {
                if (!try inputSegmentActive(&txn, active_ids, old_id)) {
                    txn.abort();
                    return false;
                }
            }
        }

        // Each replacement owns its bytes once staged. Release the scratch
        // copy before staging the next output or preparing the writer. Empty
        // slots keep cleanup safe on partial staging and commit failures.
        if (self.segment_files == null) for (replacements, segment_bytes_list) |*replacement, *bytes| {
            if (transfer) |handoff| {
                if (try txn.adoptInlineSegment(replacement.id, bytes, handoff)) |pinned| {
                    replacement.data = pinned;
                    replacements_initialized += 1;
                    continue;
                }
            }
            replacement.data = try txn.putInlineSegment(replacement.id, bytes.*) orelse try self.materializeSegmentData(replacement.id, bytes.*);
            replacements_initialized += 1;
            scratch_alloc.free(bytes.*);
            bytes.* = &.{};
        };
        if (profile) |t| t.mark(&t.txn_open_validate_ns);
        var writer_publication = try self.writer.prepareSegmentsManyDataWithScratch(scratch_alloc, old_seg_ids, replacements);
        if (profile) |t| t.mark(&t.prepare_writer_ns);
        defer writer_publication.abort();

        if (resolution) |*r| {
            try r.addPublication(&writer_publication);
        } else for (replacements, 0..) |replacement, i| {
            const new_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, replacement.id));
            if (replacement_deleted) |deleted| {
                if (deleted[i]) |*bitmap| {
                    if (!bitmap.isEmpty()) {
                        const bitmap_bytes = try bitmap.toBytes(scratch_alloc);
                        defer scratch_alloc.free(bitmap_bytes);
                        try txn.put(.deletions, &new_seg_key, bitmap_bytes);
                    }
                }
            }
        }

        for (old_seg_ids) |old_id| {
            const old_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, old_id));
            try self.updateActiveSegments(&txn, old_id, .remove);
            txn.delete(.segments, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, old_id);
        }

        for (key_ranges[0..key_ranges_initialized]) |key_range| {
            try self.saveSegmentRangeWithAllocator(scratch_alloc, &txn, key_range.seg_id, key_range);
            try self.updateActiveSegments(&txn, key_range.seg_id, .add);
        }
        if (profile) |t| t.mark(&t.metadata_ns);
        if (builtin.is_test) try pauseMergeCommitForTest();
        try txn.commit();

        if (profile) |t| t.mark(&t.commit_ns);
        writer_publication.publish();
        if (resolution) |*r| r.install();
        if (profile) |t| t.mark(&t.swap_ns);
        published_to_writer = true;
        return true;
    }

    pub fn removeSegments(self: *PersistentIndex, old_seg_ids: []const u64) !void {
        if (old_seg_ids.len == 0) return;
        self.lockStorage();
        defer self.unlockStorage();
        try self.removeSegmentsLocked(old_seg_ids);
    }

    fn removeSegmentsLocked(self: *PersistentIndex, old_seg_ids: []const u64) !void {
        if (old_seg_ids.len == 0) return;

        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Background structural removal (a merge that produced no surviving
        // segment, or a split with no remainder) -- the same "safe to redo
        // after a crash" ride-along as replaceSegmentsWithReservedId's
        // merge publication: the old segments simply stay active until this
        // commits, so a lost attempt just means removal is retried on the
        // next pass. See MainTxn.setDurable.
        txn.setDurable(false);
        var writer_publication = try self.writer.prepareSegmentsManyData(old_seg_ids, &.{});
        defer writer_publication.abort();
        // Unlike compaction replacement, structural removal is not a proof
        // that the old source cut is still represented by this generation.
        txn.delete(.meta, projection_seal.metadata_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };

        for (old_seg_ids) |old_id| {
            const old_seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, old_id));
            try self.updateActiveSegments(&txn, old_id, .remove);
            txn.delete(.segments, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(.deletions, &old_seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try self.deleteSegmentRange(&txn, old_id);
        }

        var counter_floor: SegmentCounterFloor = .{ .floor = 0 };
        defer counter_floor.deinit();
        try self.saveSegmentCounterFloor(&txn, &counter_floor, self.writer.next_segment_id);
        try txn.commit();
        writer_publication.publish();
    }

    /// Whether this index's merges decide their doc map entries and
    /// tombstones at the commit's tip (`MergeResolution`): a native catalog
    /// index whose doc map is complete.
    fn resolvesAtTip(self: *const PersistentIndex) bool {
        return self.keepsDocMap() and self.versioned;
    }

    /// `meta/next_seg_id` at a resolver's tip, or 0 when unset.
    fn tipSegmentCounter(tip: native_catalog_backend.TipReader, a: Allocator) !u64 {
        const bytes = (try tip.get(a, runtimeNamespace(.meta).name, meta_next_seg_id)) orelse return 0;
        return try decodeNextSegmentId(bytes);
    }

    /// Raises `meta/next_seg_id` at the commit's tip to at least `floor`,
    /// then past `count` more ids it reserves (`first` once resolved). It
    /// never lowers a value another process advanced, so ids are never
    /// handed out twice.
    const SegmentCounterFloor = struct {
        floor: u64,
        count: u64 = 0,
        first: u64 = 0,
        resolver: ?native_catalog_backend.Resolver = null,

        fn stage(self: *SegmentCounterFloor, alloc: Allocator, txn: *MainTxn, epoch_backend: ?*native_catalog_backend.Backend) !void {
            self.resolver = .init(alloc, self, resolve);
            self.resolver.?.stamp_backend = epoch_backend;
            try txn.stageResolver(&self.resolver.?);
        }

        fn deinit(self: *SegmentCounterFloor) void {
            if (self.resolver) |*resolver| resolver.deinit();
            self.resolver = null;
        }

        fn resolve(ptr: *anyopaque, tip: native_catalog_backend.TipReader, resolver: *native_catalog_backend.Resolver) anyerror!void {
            const self: *SegmentCounterFloor = @ptrCast(@alignCast(ptr));
            const current = try tipSegmentCounter(tip, resolver.arena.allocator());
            self.first = @max(current, self.floor);
            const next = self.first + self.count;
            if (next != current) try resolver.put(runtimeNamespace(.meta).name, meta_next_seg_id, &nextSegmentIdValue(next, 0));
        }
    };

    /// Raises the segment counter to at least `value`: at the tip for a
    /// native catalog index, blind otherwise. `floor` lives until commit.
    fn saveSegmentCounterFloor(self: *PersistentIndex, txn: *MainTxn, floor: *SegmentCounterFloor, value: u64) !void {
        if (!self.keepsDocMap()) return saveNextSegmentId(txn, value);
        floor.* = .{ .floor = value };
        try floor.stage(self.alloc, txn, self.nativeCatalogBackend());
    }

    /// `count` consecutive segment ids, the first returned. A native catalog
    /// index reserves them at the tip in their own commit, so a process
    /// whose counter is behind another's never reuses an id.
    fn reserveSegmentIdRange(self: *PersistentIndex, count: u64) !u64 {
        self.writer.lockMutex();
        const memory_next = self.writer.next_segment_id;
        if (!self.keepsDocMap()) {
            self.writer.next_segment_id += count;
            self.writer.mu.unlock();
            return memory_next;
        }
        // Ids already reserved at the tip by this process: no commit.
        if (self.reserved_segment_ids.end - self.reserved_segment_ids.next >= count) {
            const first = self.reserved_segment_ids.next;
            self.reserved_segment_ids.next += count;
            self.writer.mu.unlock();
            return first;
        }
        self.writer.mu.unlock();
        // Reserve a block, so a process publishing many segments (merges,
        // replay) pays one commit per block, not per segment. Unused ids
        // are only gaps.
        const block = @max(count, segment_id_reservation_block);
        var reservation: SegmentCounterFloor = .{ .floor = memory_next, .count = block };
        defer reservation.deinit();
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        // Lost with a crash only together with every publication using it.
        txn.setDurable(false);
        try reservation.stage(self.alloc, &txn, self.nativeCatalogBackend());
        try txn.commit();
        self.writer.lockMutex();
        defer self.writer.mu.unlock();
        self.writer.next_segment_id = @max(self.writer.next_segment_id, reservation.first + block);
        self.reserved_segment_ids = .{ .next = reservation.first + count, .end = reservation.first + block };
        return reservation.first;
    }

    /// A background publication's version decisions (a replay or rebuild
    /// segment, a copied segment, replayed deletes), made at its commit's tip
    /// (`resolveVersionsAlloc`). The newly dead versions are installed in
    /// memory once the commit is durable and the publication's segments are
    /// in the writer snapshot.
    pub const VersionResolution = struct {
        index: *PersistentIndex,
        arena: std.heap.ArenaAllocator,
        changes: std.ArrayListUnmanaged(VersionedChange) = .empty,
        extra_dead: std.ArrayListUnmanaged(u64) = .empty,
        newly_dead: std.ArrayListUnmanaged(u64) = .empty,
        routing_queued: bool = false,
        result_arena: std.heap.ArenaAllocator,
        resolver: ?native_catalog_backend.Resolver = null,

        pub fn init(index: *PersistentIndex) VersionResolution {
            return .{ .index = index, .arena = .init(index.alloc), .result_arena = .init(index.alloc) };
        }

        pub fn deinit(self: *VersionResolution) void {
            if (self.resolver) |*resolver| resolver.deinit();
            self.result_arena.deinit();
            self.arena.deinit();
        }

        /// Every copy `segment_bytes` publishes, and those its `deleted`
        /// bitmap tombstones (dead already).
        pub fn addSegment(self: *VersionResolution, segment_bytes: []const u8, deleted: ?*const roaring.RoaringBitmap) !void {
            const a = self.arena.allocator();
            const copies = try segmentCopiesAlloc(a, segment_bytes);
            for (copies, 0..) |copy, local| {
                if (deleted) |bitmap| if (bitmap.contains(@intCast(local))) {
                    try self.extra_dead.append(a, copy.version);
                    continue;
                };
                try self.changes.append(a, copy);
            }
        }

        // Prepared projections can be released before an inline commit.
        // Own every key until the version resolver has staged the decision.
        pub fn addWithdrawals(self: *VersionResolution, withdrawals: []const VersionedChange) !void {
            for (withdrawals) |change| {
                if (!DocVersion.isDeletion(change.version) or change.version == DocVersion.current_deletion)
                    return error.InvalidDocVersion;
                try self.addDelete(change.key, DocVersion.order(change.version));
            }
        }

        pub fn addDelete(self: *VersionResolution, key: []const u8, version: u64) !void {
            const a = self.arena.allocator();
            try self.changes.append(a, .{ .key = try a.dupe(u8, key), .version = DocVersion.deletion(version) });
        }

        pub fn stage(self: *VersionResolution, txn: *MainTxn) !void {
            self.resolver = .init(self.index.alloc, self, resolve);
            self.resolver.?.stamp_backend = self.index.nativeCatalogBackend();
            try txn.stageResolver(&self.resolver.?);
        }

        /// The resolver, for a caller that stages it into a transaction of
        /// its own (an inline write, through `commit_participant.View`).
        pub fn resolverForStaging(self: *VersionResolution) *native_catalog_backend.Resolver {
            if (self.resolver == null) {
                self.resolver = .init(self.index.alloc, self, resolve);
                self.resolver.?.stamp_backend = self.index.nativeCatalogBackend();
            }
            return &self.resolver.?;
        }

        /// Committed: the decided values and `extra` (the publication's own
        /// records) go to the mirror, except keys a later committed decision
        /// set since (installs can run out of commit order).
        pub fn applyToMirror(self: *const VersionResolution, extra: []const native_catalog_backend.Mutation) !void {
            const backend = self.index.nativeCatalogBackend() orelse return error.NotNativeCatalogBackend;
            const resolver = if (self.resolver) |*r| r else return backend.applyDecided(extra, 0);
            try backend.applyDecided(extra, resolver.stamp);
            try backend.applyDecided(resolver.outputs.items, resolver.stamp);
        }

        /// The versions of this resolution's own copies that were dead at its
        /// commit (born behind a newer copy), as a set.
        pub fn collectDeadAtCommit(self: *const VersionResolution, allocator: std.mem.Allocator, out: *std.AutoHashMapUnmanaged(u64, void)) !void {
            try out.ensureUnusedCapacity(allocator, @intCast(self.newly_dead.items.len + self.extra_dead.items.len));
            for (self.newly_dead.items) |version| out.putAssumeCapacity(version, {});
            for (self.extra_dead.items) |version| out.putAssumeCapacity(version, {});
        }

        /// Copies a caller already holds (an inline segment's).
        pub fn addCopies(self: *VersionResolution, copies: []const VersionedChange) !void {
            try self.changes.appendSlice(self.arena.allocator(), copies);
        }

        /// What the resolver decided once the commit ran, for the mirror.
        pub fn decidedMutations(self: *const VersionResolution) []const native_catalog_backend.Mutation {
            const resolver = self.resolver orelse return &.{};
            return resolver.outputs.items;
        }

        fn resolve(ptr: *anyopaque, tip: native_catalog_backend.TipReader, resolver: *native_catalog_backend.Resolver) anyerror!void {
            const self: *VersionResolution = @ptrCast(@alignCast(ptr));
            _ = self.result_arena.reset(.retain_capacity);
            self.newly_dead = .empty;
            var dead = std.ArrayListUnmanaged(u64).empty;
            try resolveVersionsAlloc(resolver.arena.allocator(), tip, self.changes.items, self.extra_dead.items, &resolver.outputs, &dead);
            try self.newly_dead.appendSlice(self.result_arena.allocator(), dead.items);
        }

        pub fn install(self: *VersionResolution) void {
            self.index.installDeadVersions(self.newly_dead.items);
        }

        /// The group completion never decodes old segments under the apply
        /// guard. A miss that needs a column is prepared by the ticket waiter.
        pub fn needsVersionColumns(self: *VersionResolution) !bool {
            if (self.newly_dead.items.len == 0) return false;
            const snap = self.index.writer.acquireSnapshot();
            defer snap.release();
            const locations = &self.index.version_locations;
            @import("antfly_platform").sync.lockYielding(&locations.mutex);
            defer locations.mutex.unlock();
            for (self.newly_dead.items) |version| {
                if (try locations.lookupLocked(snap, version, &.empty) != null) continue;
                for (snap.segments) |*segment| if (!locations.segments.contains(segment.id)) return true;
                break;
            }
            return false;
        }

        pub fn prepareVersionColumns(self: *VersionResolution) !void {
            const snap = self.index.writer.acquireSnapshot();
            defer snap.release();
            const locations = &self.index.version_locations;
            var ids = std.ArrayListUnmanaged(u64).empty;
            defer ids.deinit(self.index.alloc);
            {
                @import("antfly_platform").sync.lockYielding(&locations.mutex);
                defer locations.mutex.unlock();
                for (snap.segments) |*segment| {
                    if (!locations.segments.contains(segment.id)) try ids.append(self.index.alloc, segment.id);
                }
            }
            try self.index.installMissingVersionColumns(snap, ids.items);
            self.index.settleVersionLocations();
        }

        pub fn installChecked(self: *VersionResolution) !void {
            if (self.newly_dead.items.len == 0) return;
            try self.index.installDeadVersionsOrError(self.newly_dead.items, &self.routing_queued);
        }
    };

    /// Versions for the next `count` documents a rebuild indexes, at the
    /// rebuild's cut (the replay sequence its rows are read at; the first
    /// reservation after a reset fixes it): `DocVersion.ofRebuild(cut, first +
    /// i)`. Reserved at the tip in a commit of their own, so a resumed rebuild
    /// never reissues one.
    pub fn reserveRebuildVersions(self: *PersistentIndex, cut: u64, count: u64) !struct { cut: u64, first: u64 } {
        const Reservation = struct {
            cut: u64,
            count: u64,
            first: u64 = 0,
            fn resolve(ptr: *anyopaque, tip: native_catalog_backend.TipReader, resolver: *native_catalog_backend.Resolver) anyerror!void {
                const r: *@This() = @ptrCast(@alignCast(ptr));
                const meta = runtimeNamespace(.meta).name;
                if (try tip.get(resolver.arena.allocator(), meta, meta_rebuild_versions)) |bytes| {
                    if (bytes.len != 16) return error.InvalidRebuildVersions;
                    r.cut = std.mem.readInt(u64, bytes[0..8], .little);
                    r.first = std.mem.readInt(u64, bytes[8..16], .little);
                } else r.first = 0;
                var value: [16]u8 = undefined;
                std.mem.writeInt(u64, value[0..8], r.cut, .little);
                std.mem.writeInt(u64, value[8..16], r.first + r.count, .little);
                try resolver.put(meta, meta_rebuild_versions, &value);
            }
        };
        var reservation: Reservation = .{ .cut = cut, .count = count };
        var resolver = native_catalog_backend.Resolver.init(self.alloc, &reservation, Reservation.resolve);
        defer resolver.deinit();
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        txn.setDurable(false);
        try txn.stageResolver(&resolver);
        try txn.commit();
        return .{ .cut = reservation.cut, .first = reservation.first };
    }

    /// A merge's publication decided at the commit's tip. Versions do not
    /// move, so a merge writes nothing per document: at the tip it refuses
    /// when an input is no longer active (another process merged it away),
    /// removes from the dead set the versions it dropped (no other segment
    /// can hold them: a version belongs to one copy), and raises the segment
    /// counter past its outputs. Once durable, each output's deletion bitmap
    /// is derived from the committed dead set, so a copy that died while the
    /// merge built is dead in the output too.
    const MergeResolution = struct {
        index: *PersistentIndex,
        old_seg_ids: []const u64,
        output_ids: std.ArrayListUnmanaged(u64) = .empty,
        output_versions: std.AutoHashMapUnmanaged(u64, void) = .empty,
        dropped: std.ArrayListUnmanaged(u64) = .empty,
        dropped_collected: bool = false,
        resolver: ?native_catalog_backend.Resolver = null,

        fn init(index: *PersistentIndex, old_seg_ids: []const u64) MergeResolution {
            return .{ .index = index, .old_seg_ids = old_seg_ids };
        }

        fn deinit(self: *MergeResolution) void {
            if (self.resolver) |*resolver| resolver.deinit();
            self.output_ids.deinit(self.index.alloc);
            self.output_versions.deinit(self.index.alloc);
            self.dropped.deinit(self.index.alloc);
        }

        /// Stages the resolver; it must be the commit's first mutation, so
        /// it reads the inputs' active markers before the commit removes
        /// them. Outputs are added after, before the commit.
        fn stage(self: *MergeResolution, txn: *MainTxn) !void {
            self.resolver = .init(self.index.alloc, self, resolve);
            self.resolver.?.stamp_backend = self.index.nativeCatalogBackend();
            try txn.stageResolver(&self.resolver.?);
        }

        // The prepared snapshot already owns validated readers. Decode
        // each version column once and release it before the next segment.
        fn addPublication(self: *MergeResolution, publication: *const index_mod.IndexWriter.PreparedSegmentReplacement) !void {
            const a = self.index.alloc;
            for (publication.addedSegments()) |*segment| {
                try self.output_ids.append(a, segment.id);
                const versions = (try segment.reader.docVersionsAlloc(a)) orelse continue;
                defer a.free(versions);
                for (versions) |version| if (version != 0) try self.output_versions.put(a, version, {});
            }
        }

        /// The inputs' versions the outputs do not carry.
        fn collectDropped(self: *MergeResolution) !void {
            const a = self.index.alloc;
            const snap = self.index.writer.acquireSnapshot();
            defer snap.release();
            for (snap.segments) |*segment| {
                if (std.mem.indexOfScalar(u64, self.old_seg_ids, segment.id) == null) continue;
                const versions = (try segment.reader.docVersionsAlloc(a)) orelse continue;
                defer a.free(versions);
                for (versions) |version| {
                    if (version == 0 or self.output_versions.contains(version)) continue;
                    try self.dropped.append(a, version);
                }
            }
        }

        fn resolve(ptr: *anyopaque, tip: native_catalog_backend.TipReader, resolver: *native_catalog_backend.Resolver) anyerror!void {
            const self: *MergeResolution = @ptrCast(@alignCast(ptr));
            if (!self.dropped_collected) {
                try self.collectDropped();
                self.output_versions.deinit(self.index.alloc);
                self.output_versions = .empty;
                self.dropped_collected = true;
            }
            const a = resolver.arena.allocator();
            const meta = runtimeNamespace(.meta).name;
            for (self.old_seg_ids) |old_id| {
                if (isL0SegmentId(old_id)) {
                    const key = l0Key(old_id);
                    if (try tip.get(a, l0_namespace, &key) == null) return error.IndexScopeChanged;
                    continue;
                }
                const marker = activeSegmentMetaKey(old_id);
                if (try tip.get(a, meta, &marker) == null) return error.IndexScopeChanged;
            }
            try stageDeadVersionsAlloc(a, tip, self.dropped.items, .remove, &resolver.outputs);
            var counter_floor: u64 = 0;
            for (self.output_ids.items) |seg_id| counter_floor = @max(counter_floor, seg_id + 1);
            const current = try tipSegmentCounter(tip, a);
            if (counter_floor > current) try resolver.put(meta, meta_next_seg_id, &nextSegmentIdValue(counter_floor, 0));
        }

        fn install(self: *MergeResolution) void {
            self.installOrError() catch |err| {
                std.log.err("full-text merge output deletions could not be derived err={s}", .{@errorName(err)});
            };
        }

        fn installOrError(self: *MergeResolution) !void {
            const alloc = self.index.alloc;
            var txn = try self.index.beginReadMainTxn();
            defer txn.abort();
            var dead = try DeadVersions.load(alloc, &txn);
            defer dead.deinit();
            const snap = self.index.writer.acquireSnapshot();
            defer snap.release();
            for (snap.segments) |*segment| {
                if (std.mem.indexOfScalar(u64, self.output_ids.items, segment.id) == null) continue;
                var bitmap = (try derivedDeletionBitmap(alloc, segment.reader.encoded(), &dead)) orelse continue;
                defer bitmap.deinit();
                var locals = std.ArrayListUnmanaged(u32).empty;
                defer locals.deinit(alloc);
                var it = bitmap.iterator();
                while (it.next()) |local| try locals.append(alloc, local);
                try self.index.writer.applyCommittedDeletes(segment.id, locals.items);
            }
        }
    };

    /// Whether this index keeps a doc map (see `DocVersion`).
    pub fn keepsDocMap(self: *const PersistentIndex) bool {
        return self.main_backend == .native_catalog;
    }

    /// Commits `seg_id`. For a versioned index, `resolution` (required) has
    /// the segment's copies decided at the tip; the caller installs it once
    /// the segment is in the writer snapshot.
    fn persistSegment(self: *PersistentIndex, txn: *MainTxn, seg_id: u64, segment_bytes: []const u8, lsn: u64, resolution: ?*VersionResolution) !void {
        var key_range = try extractSegmentKeyRange(self.alloc, segment_bytes);
        defer key_range.deinit(self.alloc);

        if (self.resolvesAtTip()) {
            const r = resolution orelse return error.MissingDocVersion;
            try r.addSegment(segment_bytes, null);
            try r.stage(txn);
        }

        try self.saveSegmentRange(txn, seg_id, key_range);

        // Update active segments list
        try self.updateActiveSegments(txn, seg_id, .add);

        // Update committed_lsn
        const lsn_bytes = std.mem.toBytes(std.mem.nativeToLittle(u64, lsn));
        try txn.put(.meta, meta_committed_lsn, &lsn_bytes);

        try txn.commit();
        self.committed_lsn = lsn;
    }

    fn updateActiveSegments(self: *PersistentIndex, txn: *MainTxn, seg_id: u64, op: enum { add, remove }) !void {
        if (isL0SegmentId(seg_id)) {
            // A level-0 segment is its one record: retiring it deletes it.
            std.debug.assert(op == .remove);
            const key = l0Key(seg_id);
            txn.delete(.l0, &key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            return;
        }
        try self.clearCompletedRetirementMarkersInTxn(txn);
        const marker_key = activeSegmentMetaKey(seg_id);
        switch (op) {
            .add => try txn.put(.meta, &marker_key, &.{1}),
            .remove => {
                txn.delete(.meta, &marker_key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
                if (self.segment_files != null) {
                    const retired_key = retiredSegmentMetaKey(seg_id);
                    try txn.put(.meta, &retired_key, &.{1});
                }
            },
        }
        txn.delete(.meta, meta_active_segments) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }

    /// A native catalog index opened writable without the versioned format:
    /// an empty one is stamped now; one with segments is flagged for its
    /// owner to reset and rebuild from the primary rows. A read-only open
    /// keeps the older format's stored deletion bitmaps.
    fn ensureVersionedFormatLocked(self: *PersistentIndex) !void {
        if (self.versioned or self.read_only) return;
        if (self.writer.snapshot().segments.len != 0) {
            self.needs_version_rebuild = true;
            return;
        }
        var tip_entries: []native_catalog_backend.Entry = &.{};
        defer if (tip_entries.len != 0) native_catalog_backend.Backend.freeEntries(self.alloc, tip_entries);
        switch (self.main_store_owner) {
            .native_catalog => |backend| tip_entries = try backend.loadTipEntriesAlloc(self.alloc),
            else => {},
        }
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        for (tip_entries) |entry| try txn.delete(.docmap, entry.key);
        try deleteAllInKeyspace(self.alloc, &txn, .dead);
        var format: [4]u8 = undefined;
        std.mem.writeInt(u32, &format, text_storage_format_versions, .little);
        try txn.put(.meta, meta_text_storage_format, &format);
        try txn.commit();
        self.versioned = true;
    }

    fn deleteAllInKeyspace(alloc: Allocator, txn: *MainTxn, keyspace: MainKeyspace) !void {
        var keys = std.ArrayListUnmanaged([]u8).empty;
        defer {
            for (keys.items) |key| alloc.free(key);
            keys.deinit(alloc);
        }
        {
            var cursor = txn.openCursor(keyspace) catch |err| switch (err) {
                error.NotFound => return,
                else => return err,
            };
            defer cursor.close();
            var entry = try cursor.first();
            while (entry) |item| : (entry = try cursor.next()) try keys.append(alloc, try alloc.dupe(u8, item.key));
        }
        for (keys.items) |key| try txn.delete(keyspace, key);
    }

    /// Where each version of the loaded segments sits. Filled lazily from
    /// the writer snapshot's version columns, so no publication path needs
    /// to maintain it; an entry naming a segment no longer in the snapshot
    /// is stale (a merge moved or dropped the copy) and is looked up again.
    pub const VersionLocations = struct {
        mutex: std.atomic.Mutex = .unlocked,
        /// Where each routed version sits: one probe per death.
        route: RouteMap = .{},
        /// Attached segments, by id. One attached by a refresh joins `route`
        /// in bounded steps (`pending`, looked up through its own index until
        /// then), and a detached one leaves it the same way (`retiring`), so
        /// attaching or detaching costs the same whatever the segment's
        /// size, and no lock holder walks more than `step_budget` versions.
        /// Each queue removes a segment in O(1), wherever it is.
        segments: std.AutoHashMapUnmanaged(u64, *SegmentVersions) = .empty,
        pending: std.DoublyLinkedList = .{},
        /// Column entries `pending` has yet to route.
        pending_versions: usize = 0,
        routed: std.DoublyLinkedList = .{},
        /// Routed segments moving into a replacement table, while the
        /// table it replaced still answers for them.
        rerouting: std.DoublyLinkedList = .{},
        retiring: std.DoublyLinkedList = .{},
        /// Versions a committed death named before their level-0 segment was
        /// installed (a later commit's install ran first). The segment's
        /// install takes them.
        parked: std.AutoHashMapUnmanaged(u64, void) = .empty,

        const Location = struct { seg_id: u64, local_id: u32 };
        const step_budget = 4096;

        /// `version` → location, in tables no lock holder grows: one that
        /// runs out of room, or fills with tombstones, is replaced by a
        /// table allocated outside the lock (`grow`), and the routed
        /// segments move over in bounded steps while the old one answers
        /// for them.
        pub const RouteMap = struct {
            const Map = std.AutoHashMapUnmanaged(u64, Location);
            live: Map = .empty,
            /// Removals from `live`: tombstones, which lengthen its misses.
            live_removed: usize = 0,
            old: Map = .empty,
            /// Capacity the next table needs; 0 while none is wanted.
            wanted: usize = 0,
            /// Bumped by every swap: see `SegmentVersions.table`.
            generation: u32 = 0,

            fn get(self: *const RouteMap, version: u64) ?Location {
                return self.live.get(version) orelse self.old.get(version);
            }

            /// Removes `version`'s route if it names `seg_id`.
            fn removeIf(self: *RouteMap, version: u64, seg_id: u64) void {
                if (self.live.get(version)) |location| if (location.seg_id == seg_id) {
                    _ = self.live.remove(version);
                    self.live_removed += 1;
                };
                if (self.old.get(version)) |location| if (location.seg_id == seg_id) {
                    _ = self.old.remove(version);
                };
            }

            fn deinit(self: *RouteMap, alloc: Allocator) void {
                self.live.deinit(alloc);
                self.old.deinit(alloc);
                self.* = .{};
            }
        };

        pub const SegmentVersions = struct {
            seg_id: u64,
            /// Local order: routes it in, and later out.
            column: []u64,
            /// Until routed: lookups for a pending segment.
            by_version: std.AutoHashMapUnmanaged(u64, u32) = .empty,
            node: std.DoublyLinkedList.Node = .{},
            queue: Queue = .pending,
            /// The route table generation its entries belong to. A routed
            /// segment from an older generation is rerouting, and a pending
            /// one restarts, so a swap retags nothing.
            table: u32 = 0,
            /// Column entries its queue has walked: rerouting walks down
            /// from a routed segment's end, so a whole table's segments
            /// start rerouting in O(1).
            cursor: usize = 0,

            const Queue = enum { pending, routed, retiring };

            /// Decodes the column; `indexed` also builds the lookup a
            /// pending segment answers through. Needs no lock.
            fn build(alloc: Allocator, segment: *const index_mod.SegmentEntry, indexed: bool) !*SegmentVersions {
                const column = (try segment.reader.docVersionsAlloc(alloc)) orelse try alloc.alloc(u64, 0);
                const index = alloc.create(SegmentVersions) catch |err| {
                    alloc.free(column);
                    return err;
                };
                // The index owns the column from here.
                index.* = .{ .seg_id = segment.id, .column = column };
                errdefer index.destroy(alloc);
                if (indexed) {
                    try index.by_version.ensureTotalCapacity(alloc, @intCast(column.len));
                    for (column, 0..) |version, local| {
                        if (version != 0) index.by_version.putAssumeCapacity(version, @intCast(local));
                    }
                }
                return index;
            }

            fn of(node: *std.DoublyLinkedList.Node) *SegmentVersions {
                return @alignCast(@fieldParentPtr("node", node));
            }

            fn destroy(self: *SegmentVersions, alloc: Allocator) void {
                self.by_version.deinit(alloc);
                alloc.free(self.column);
                alloc.destroy(self);
            }
        };

        /// Where `version` sits among `snap`'s segments other than
        /// `excluded`. A merge carries versions into its output, so a route
        /// may name a retired input; the output is then pending or routed.
        /// A miss probes each pending segment, which `settle` keeps few.
        fn lookupLocked(self: *const VersionLocations, snap: *const index_mod.IndexSnapshot, version: u64, excluded: *const std.AutoHashMapUnmanaged(u64, void)) !?Location {
            if (self.route.get(version)) |location| {
                if ((try snap.segmentIndex(location.seg_id)) != null and !excluded.contains(location.seg_id)) return location;
            }
            var node = self.pending.first;
            while (node) |n| : (node = n.next) {
                const index = SegmentVersions.of(n);
                const local = index.by_version.get(version) orelse continue;
                if ((try snap.segmentIndex(index.seg_id)) != null and !excluded.contains(index.seg_id)) return .{ .seg_id = index.seg_id, .local_id = local };
            }
            return null;
        }

        /// O(1): routing follows in `advanceLocked`, and `index` must carry
        /// its pending lookup (`build` with `indexed`). On error the caller
        /// still owns `index`.
        fn attachLocked(self: *VersionLocations, alloc: Allocator, index: *SegmentVersions) !void {
            const slot = try self.segments.getOrPut(alloc, index.seg_id);
            if (slot.found_existing) return error.InvalidSegment;
            slot.value_ptr.* = index;
            index.queue = .pending;
            index.table = self.route.generation;
            index.cursor = 0;
            self.pending.append(&index.node);
            self.pending_versions += index.column.len;
        }

        /// O(1): unrouting follows in `advanceLocked`.
        fn detachLocked(self: *VersionLocations, alloc: Allocator, seg_id: u64) void {
            const index = (self.segments.fetchRemove(seg_id) orelse return).value;
            switch (index.queue) {
                .pending => {
                    self.pending.remove(&index.node);
                    self.pending_versions -= index.column.len - index.cursor;
                },
                .routed => if (index.table == self.route.generation) self.routed.remove(&index.node) else self.rerouting.remove(&index.node),
                .retiring => unreachable,
            }
            index.by_version.clearAndFree(alloc);
            index.queue = .retiring;
            index.cursor = 0;
            self.retiring.append(&index.node);
        }

        /// At most `step_budget` column entries of routing and unrouting.
        /// Retirement gets half before routing starts and whatever routing
        /// leaves; a segment finishing costs one entry, so empty columns
        /// are bounded too. Never allocates a route table: routing that
        /// needs one waits for `grow`.
        fn advanceLocked(self: *VersionLocations, alloc: Allocator) void {
            var budget: usize = step_budget;
            budget -= self.retireLocked(alloc, step_budget / 2);
            budget -= self.rerouteLocked(alloc, budget);
            budget -= self.routeLocked(alloc, budget);
            _ = self.retireLocked(alloc, budget);
        }

        fn retireLocked(self: *VersionLocations, alloc: Allocator, budget: usize) usize {
            var left = budget;
            while (left != 0) {
                const index = SegmentVersions.of(self.retiring.first orelse break);
                const end = @min(index.column.len, index.cursor + left);
                left -= end - index.cursor;
                while (index.cursor < end) : (index.cursor += 1) self.route.removeIf(index.column[index.cursor], index.seg_id);
                if (index.cursor != index.column.len) break;
                self.retiring.remove(&index.node);
                index.destroy(alloc);
                if (left != 0) left -= 1;
            }
            return budget - left;
        }

        /// Moves routed segments into the table that replaced theirs,
        /// keeping each entry the old table holds for the segment. Room
        /// was reserved for all of them when the table was swapped in.
        fn rerouteLocked(self: *VersionLocations, alloc: Allocator, budget: usize) usize {
            var left = budget;
            while (left != 0) {
                const index = SegmentVersions.of(self.rerouting.first orelse break);
                const start = index.cursor - @min(index.cursor, left);
                left -= index.cursor - start;
                while (index.cursor > start) {
                    index.cursor -= 1;
                    const version = index.column[index.cursor];
                    const location = self.route.old.get(version) orelse continue;
                    if (location.seg_id != index.seg_id or self.route.live.available == 0) continue;
                    self.route.live.putAssumeCapacity(version, location);
                }
                if (index.cursor != 0) break;
                self.rerouting.remove(&index.node);
                index.table = self.route.generation;
                index.cursor = index.column.len;
                self.routed.append(&index.node);
                if (left != 0) left -= 1;
            }
            if (self.rerouting.first == null and self.route.old.capacity() != 0) {
                self.route.old.deinit(alloc);
                self.route.old = .empty;
            }
            return budget - left;
        }

        fn routeLocked(self: *VersionLocations, alloc: Allocator, budget: usize) usize {
            // Waits for rerouting, so the old table frees first and the
            // new one keeps the room reserved for it.
            if (self.route.old.capacity() != 0) return 0;
            var left = budget;
            while (left != 0) {
                const index = SegmentVersions.of(self.pending.first orelse break);
                // Its routed part was in a replaced table: restart.
                if (index.table != self.route.generation) {
                    self.pending_versions += index.cursor;
                    index.cursor = 0;
                    index.table = self.route.generation;
                }
                const room: usize = self.route.live.available;
                const end = @min(index.column.len, index.cursor + @min(left, room));
                left -= end - index.cursor;
                self.pending_versions -= end - index.cursor;
                while (index.cursor < end) : (index.cursor += 1) {
                    const version = index.column[index.cursor];
                    if (version != 0) self.route.live.putAssumeCapacity(version, .{ .seg_id = index.seg_id, .local_id = @intCast(index.cursor) });
                }
                if (index.cursor != index.column.len) {
                    if (self.route.live.available == 0) self.wantTableLocked();
                    break;
                }
                index.by_version.clearAndFree(alloc);
                self.pending.remove(&index.node);
                index.queue = .routed;
                self.routed.append(&index.node);
                if (left != 0) left -= 1;
            }
            // Tombstones lengthen every miss: rebuild once they dominate.
            if (self.route.live_removed > self.route.live.capacity() / 2) self.wantTableLocked();
            return budget - left;
        }

        fn wantTableLocked(self: *VersionLocations) void {
            self.route.wanted = 2 * (self.route.live.count() + self.pending_versions) + step_budget;
        }

        /// Swaps in `table`, allocated outside the lock, in O(1): routed
        /// segments reroute into it in bounded steps, and pending ones
        /// restart when next routed, since their routed part sits in the
        /// table being replaced. The generation marks both.
        fn swapTableLocked(self: *VersionLocations, table: *RouteMap.Map) void {
            std.debug.assert(self.route.old.capacity() == 0 and self.rerouting.first == null);
            self.route.old = self.route.live;
            self.route.live = table.*;
            table.* = .empty;
            self.route.live_removed = 0;
            self.route.wanted = 0;
            self.rerouting = self.routed;
            self.routed = .{};
            self.route.generation +%= 1;
        }

        /// Routes and unroutes everything queued, one bounded step per lock
        /// hold, allocating any table the route asks for between holds.
        /// For a caller holding no lock, after attaching or detaching.
        fn settle(self: *VersionLocations, alloc: Allocator) void {
            while (true) {
                const wanted = wanted: {
                    @import("antfly_platform").sync.lockYielding(&self.mutex);
                    defer self.mutex.unlock();
                    self.advanceLocked(alloc);
                    if (self.route.wanted == 0 and self.pending.first == null and self.rerouting.first == null and self.retiring.first == null) return;
                    break :wanted self.route.wanted;
                };
                if (wanted != 0) self.grow(alloc, wanted) catch return;
            }
        }

        /// Allocates a route table of `capacity` outside the lock and swaps
        /// it in if one is still wanted.
        fn grow(self: *VersionLocations, alloc: Allocator, capacity: usize) !void {
            var table: RouteMap.Map = .empty;
            defer table.deinit(alloc);
            try table.ensureTotalCapacity(alloc, std.math.cast(RouteMap.Map.Size, capacity) orelse return error.OutOfMemory);
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            if (self.route.wanted == 0 or self.route.old.capacity() != 0) return;
            // Rerouting needs a slot for every route: grown since asking.
            if (table.available < self.route.live.count()) return self.wantTableLocked();
            self.swapTableLocked(&table);
        }

        /// Drops everything; lookups rebuild on demand.
        fn resetLocked(self: *VersionLocations, alloc: Allocator) void {
            self.destroyAll(alloc);
            self.route.deinit(alloc);
            self.segments.clearAndFree(alloc);
            self.pending = .{};
            self.pending_versions = 0;
            self.routed = .{};
            self.rerouting = .{};
            self.retiring = .{};
        }

        fn clear(self: *VersionLocations, alloc: Allocator) void {
            @import("antfly_platform").sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            self.resetLocked(alloc);
            self.parked.clearAndFree(alloc);
        }

        fn deinit(self: *VersionLocations, alloc: Allocator) void {
            self.resetLocked(alloc);
            self.segments.deinit(alloc);
            self.parked.deinit(alloc);
        }

        fn destroyAll(self: *VersionLocations, alloc: Allocator) void {
            var it = self.segments.valueIterator();
            while (it.next()) |index| index.*.destroy(alloc);
            while (self.retiring.popFirst()) |node| SegmentVersions.of(node).destroy(alloc);
        }
    };

    /// Marks each of `versions` deleted in the loaded segment holding it.
    /// Call only once the commit that made them dead is durable. A version
    /// in no loaded segment (another process's, or already merged away) is
    /// skipped: its segment derives the bit when loaded.
    pub fn installDeadVersions(self: *PersistentIndex, versions: []const u64) void {
        if (versions.len == 0) return;
        var routing_queued = false;
        defer if (routing_queued) self.settleVersionLocations();
        self.installDeadVersionsOrError(versions, &routing_queued) catch |err| {
            std.log.err("full-text dead versions could not be applied in memory err={s}", .{@errorName(err)});
        };
    }

    fn installDeadVersionsOrError(self: *PersistentIndex, versions: []const u64, routing_queued: *bool) !void {
        const locations = &self.version_locations;
        const snap = self.writer.acquireSnapshot();
        defer snap.release();
        // Parked deaths outlive only the publications they wait for.
        const pending = self.inline_segments_pending.load(.acquire) != 0;
        var missed = std.ArrayListUnmanaged(u64).empty;
        defer missed.deinit(self.alloc);
        var unindexed = std.ArrayListUnmanaged(u64).empty;
        defer unindexed.deinit(self.alloc);
        {
            @import("antfly_platform").sync.lockYielding(&locations.mutex);
            defer locations.mutex.unlock();
            locations.advanceLocked(self.alloc);
            if (!pending and locations.parked.count() != 0) locations.parked.clearRetainingCapacity();
            for (versions) |version| {
                // A dead version keeps its route: marking it again changes
                // nothing.
                const found = (try locations.lookupLocked(snap, version, &.empty)) orelse {
                    try missed.append(self.alloc, version);
                    continue;
                };
                try self.writer.applyCommittedDeletes(found.seg_id, &.{found.local_id});
            }
            if (missed.items.len == 0) return;
            for (snap.segments) |*segment| {
                if (!locations.segments.contains(segment.id)) try unindexed.append(self.alloc, segment.id);
            }
        }
        if (unindexed.items.len != 0) {
            routing_queued.* = true;
            try self.installMissingVersionColumns(snap, unindexed.items);
        }
        @import("antfly_platform").sync.lockYielding(&locations.mutex);
        defer locations.mutex.unlock();
        for (missed.items) |version| {
            const found = (try locations.lookupLocked(snap, version, &.empty)) orelse {
                if (pending) try locations.parked.put(self.alloc, version, {});
                continue;
            };
            try self.writer.applyCommittedDeletes(found.seg_id, &.{found.local_id});
        }
    }

    fn installMissingVersionColumns(self: *PersistentIndex, snap: *const index_mod.IndexSnapshot, ids: []const u64) !void {
        var built = try self.buildVersionLocations(snap, ids);
        defer {
            for (built.items) |index| if (index) |owned| owned.destroy(self.alloc);
            built.deinit(self.alloc);
        }
        @import("antfly_platform").sync.lockYielding(&self.version_locations.mutex);
        defer self.version_locations.mutex.unlock();
        try self.attachVersionLocationsLocked(snap, built.items);
    }

    /// Decodes each of `seg_ids` in `snap`, with the lookup a pending
    /// segment answers through. Holds no lock: this is segment-sized work.
    fn buildVersionLocations(self: *PersistentIndex, snap: *const index_mod.IndexSnapshot, seg_ids: []const u64) !std.ArrayListUnmanaged(?*VersionLocations.SegmentVersions) {
        var built = std.ArrayListUnmanaged(?*VersionLocations.SegmentVersions).empty;
        errdefer {
            for (built.items) |index| if (index) |owned| owned.destroy(self.alloc);
            built.deinit(self.alloc);
        }
        try built.ensureTotalCapacity(self.alloc, seg_ids.len);
        for (seg_ids) |seg_id| {
            const position = (try snap.segmentIndex(seg_id)) orelse continue;
            built.appendAssumeCapacity(try VersionLocations.SegmentVersions.build(self.alloc, &snap.segments[position], true));
        }
        return built;
    }

    /// Detaches every segment the current snapshot no longer serves and
    /// attaches each of `built` not attached since it was decoded, taking
    /// it out of the list. O(segments): versions move in bounded steps.
    fn attachVersionLocationsLocked(self: *PersistentIndex, source: *const index_mod.IndexSnapshot, built: []?*VersionLocations.SegmentVersions) !void {
        const locations = &self.version_locations;
        const current = self.writer.acquireSnapshot();
        defer current.release();
        var retired = std.ArrayListUnmanaged(u64).empty;
        defer retired.deinit(self.alloc);
        var indexed_it = locations.segments.keyIterator();
        while (indexed_it.next()) |seg_id| if ((try current.segmentIndex(seg_id.*)) == null) try retired.append(self.alloc, seg_id.*);
        for (retired.items) |seg_id| locations.detachLocked(self.alloc, seg_id);
        for (built) |*slot| {
            const index = slot.* orelse continue;
            if (locations.segments.contains(index.seg_id)) continue;
            const live = (try current.segmentIndex(index.seg_id)) orelse continue;
            const captured = (try source.segmentIndex(index.seg_id)) orelse continue;
            if (current.segments[live].physicalShared() != source.segments[captured].physicalShared()) continue;
            try locations.attachLocked(self.alloc, index);
            slot.* = null;
        }
    }

    fn saveNextSegmentId(txn: *MainTxn, next_segment_id: u64) !void {
        const next_segment_id_bytes = std.mem.toBytes(std.mem.nativeToLittle(u64, next_segment_id));
        try txn.put(.meta, meta_next_seg_id, &next_segment_id_bytes);
    }

    fn replayWalEntry(self: *PersistentIndex, lsn: u64, segment_bytes: []const u8) !void {
        const seg_id = self.writer.next_segment_id;
        var segment_data: ?index_mod.SegmentData = try self.materializeSegmentData(seg_id, segment_bytes);
        var rollback_segment = true;
        errdefer {
            if (rollback_segment) {
                if (segment_data) |*data| data.deinit(self.alloc);
                self.deleteSegmentFile(seg_id);
            }
        }
        var txn = try self.beginWriteMainTxn();
        errdefer txn.abort();
        if (self.segment_files == null) try txn.stageInlineSegment(self.alloc, seg_id, &segment_data.?);
        var replacement = [_]index_mod.ReplacementSegmentData{.{
            .id = seg_id,
            .data = segment_data.?,
        }};
        var writer_publication = try self.writer.prepareSegmentsManyData(&.{}, &replacement);
        defer writer_publication.abort();
        var resolution = VersionResolution.init(self);
        defer resolution.deinit();
        try self.persistSegment(&txn, seg_id, segment_bytes, lsn, &resolution);
        writer_publication.publish();
        resolution.install();
        segment_data = null;
        rollback_segment = false;
        try self.wal.truncate(lsn);
    }

    fn saveSegmentRange(
        self: *PersistentIndex,
        txn: *MainTxn,
        seg_id: u64,
        key_range: SegmentKeyRange,
    ) !void {
        return try self.saveSegmentRangeWithAllocator(self.alloc, txn, seg_id, key_range);
    }

    fn saveSegmentRangeWithAllocator(
        self: *PersistentIndex,
        alloc: Allocator,
        txn: *MainTxn,
        seg_id: u64,
        key_range: SegmentKeyRange,
    ) !void {
        _ = self;
        const range_key = segmentRangeMetaKey(seg_id);
        var buf = try alloc.alloc(u8, 8 + key_range.min_doc_key.len + key_range.max_doc_key.len);
        defer alloc.free(buf);
        buf[0..4].* = @bitCast(@as(u32, @as(u32, @intCast(key_range.min_doc_key.len))));
        @memcpy(buf[4..][0..key_range.min_doc_key.len], key_range.min_doc_key);
        const max_off = 4 + key_range.min_doc_key.len;
        buf[max_off..][0..4].* = @bitCast(@as(u32, @as(u32, @intCast(key_range.max_doc_key.len))));
        @memcpy(buf[max_off + 4 ..][0..key_range.max_doc_key.len], key_range.max_doc_key);
        try txn.put(.meta, &range_key, buf);
    }

    fn deleteSegmentRange(self: *PersistentIndex, txn: *MainTxn, seg_id: u64) !void {
        _ = self;
        const range_key = segmentRangeMetaKey(seg_id);
        txn.delete(.meta, &range_key) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }

    fn loadActiveSegmentIds(
        self: *PersistentIndex,
        txn: *MainTxn,
        alloc: Allocator,
    ) ![]u64 {
        _ = self;
        return try loadActiveSegmentIdsFromTxn(txn, alloc);
    }

    fn loadSegmentRange(
        self: *PersistentIndex,
        txn: *MainTxn,
        alloc: Allocator,
        seg_id: u64,
    ) !SegmentKeyRange {
        const range_key = segmentRangeMetaKey(seg_id);
        const encoded = txn.get(.meta, &range_key) catch |err| switch (err) {
            error.NotFound => {
                const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
                if (txn.get(.segments, &seg_key)) |segment_bytes| {
                    var rebuilt = try extractSegmentKeyRange(alloc, segment_bytes);
                    rebuilt.seg_id = seg_id;
                    return rebuilt;
                } else |segment_err| switch (segment_err) {
                    error.NotFound => {
                        if (self.segment_files) |*store| {
                            if (comptime builtin.os.tag == .freestanding) {
                                return error.NotFound;
                            }

                            const segment_path = try store.pathAlloc(seg_id);
                            defer self.alloc.free(segment_path);

                            if (store.protection) |*scope| {
                                var data = index_mod.SegmentData.fromNative(try protected_text.open(alloc, store.storage, segment_path, scope, seg_id));
                                defer data.deinit(alloc);
                                var range = try extractSegmentDataKeyRange(alloc, data);
                                range.seg_id = seg_id;
                                return range;
                            }
                            if (store.storage.vtable.open_immutable_source != null) {
                                var source = store.storage.openImmutableSource(alloc, segment_path) catch |source_err| switch (source_err) {
                                    error.FileNotFound => return error.NotFound,
                                    else => return source_err,
                                };
                                var owns_source = true;
                                defer if (owns_source) source.close();
                                if (try segment_mod.RangeSegmentReader.supports(source)) {
                                    var reader = try segment_mod.RangeSegmentReader.init(alloc, source, .{ .key_range_only = true });
                                    owns_source = false;
                                    defer reader.deinit();
                                    if (try reader.docKeyRangeOwned(alloc, std.math.maxInt(usize))) |range| {
                                        return .{ .seg_id = seg_id, .min_doc_key = range.min_key, .max_doc_key = range.max_key };
                                    }
                                    var min_key: ?[]u8 = null;
                                    errdefer if (min_key) |key| alloc.free(key);
                                    var max_key: ?[]u8 = null;
                                    errdefer if (max_key) |key| alloc.free(key);
                                    var scope = try segment_mod.RangeSegmentReader.ReadScope.init(alloc, &reader, 256 * 1024);
                                    defer scope.deinit();
                                    for (0..reader.doc_count) |doc| {
                                        const id = (try scope.storedDocIdOwned(alloc, @intCast(doc), std.math.maxInt(usize))) orelse continue;
                                        defer alloc.free(id);
                                        if (min_key == null or std.mem.order(u8, id, min_key.?) == .lt) {
                                            const next = try alloc.dupe(u8, id);
                                            if (min_key) |key| alloc.free(key);
                                            min_key = next;
                                        }
                                        if (max_key == null or std.mem.order(u8, id, max_key.?) == .gt) {
                                            const next = try alloc.dupe(u8, id);
                                            if (max_key) |key| alloc.free(key);
                                            max_key = next;
                                        }
                                    }
                                    if (min_key == null or max_key == null) return error.EmptySegment;
                                    return .{ .seg_id = seg_id, .min_doc_key = min_key.?, .max_doc_key = max_key.? };
                                }
                            }

                            const file_bytes = store.storage.readFileAlloc(
                                alloc,
                                segment_path,
                                std.math.maxInt(usize),
                            ) catch |file_err| switch (file_err) {
                                error.FileNotFound => return error.NotFound,
                                else => return file_err,
                            };
                            defer alloc.free(file_bytes);

                            var rebuilt = try extractSegmentKeyRange(alloc, file_bytes);
                            rebuilt.seg_id = seg_id;
                            return rebuilt;
                        }
                        return error.NotFound;
                    },
                    else => return segment_err,
                }
            },
            else => return err,
        };
        return try decodeSegmentRange(alloc, seg_id, encoded);
    }
};

/// A merge input is still current: an active segment, or a level-0 record
/// that is still there.
fn inputSegmentActive(txn: *PersistentIndex.MainTxn, active_ids: []const u64, seg_id: u64) !bool {
    if (!isL0SegmentId(seg_id)) return containsSegmentId(active_ids, seg_id);
    const key = l0Key(seg_id);
    _ = txn.get(.l0, &key) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return true;
}

fn loadActiveSegmentIdsFromTxn(txn: *PersistentIndex.MainTxn, alloc: Allocator) ![]u64 {
    return try loadSegmentIdsForMetaPrefix(txn, alloc, meta_active_segment_prefix);
}

fn loadRetiredSegmentIdsFromTxn(txn: *PersistentIndex.MainTxn, alloc: Allocator) ![]u64 {
    return try loadSegmentIdsForMetaPrefix(txn, alloc, meta_retired_segment_prefix);
}

fn loadSegmentIdsForMetaPrefix(txn: *PersistentIndex.MainTxn, alloc: Allocator, prefix: []const u8) ![]u64 {
    var cursor = txn.openCursor(.meta) catch |err| switch (err) {
        error.NotFound => return try alloc.alloc(u64, 0),
        else => return err,
    };
    defer cursor.close();

    var seg_ids = std.ArrayListUnmanaged(u64).empty;
    errdefer seg_ids.deinit(alloc);

    var entry = try cursor.seekAtOrAfter(prefix);
    while (entry) |item| : (entry = try cursor.next()) {
        if (!std.mem.startsWith(u8, item.key, prefix)) break;
        if (item.key.len != prefix.len + 8) continue;
        try seg_ids.append(alloc, std.mem.readInt(u64, item.key[prefix.len..][0..8], .big));
    }
    return try seg_ids.toOwnedSlice(alloc);
}

/// A document copy's version (docs/design/lite-performance/lite-full-text-storage.md):
/// `sequence << 24 | position`, where `sequence` is the replay sequence of
/// the write it indexes and `position` tells the write's copies apart. A doc
/// map value with `delete_flag` set records a delete at that version.
pub const DocVersion = struct {
    pub const delete_flag: u64 = @as(u64, 1) << 63;
    pub const position_bits = 24;
    pub const max_position: u64 = (@as(u64, 1) << position_bits) - 1;
    pub const max_sequence: u64 = (@as(u64, 1) << (63 - position_bits)) - 1;

    pub fn sequenceOf(value: u64) u39 {
        return @intCast(order(value) >> position_bits);
    }

    pub fn positionOf(value: u64) u24 {
        return @truncate(value);
    }

    pub fn of(sequence: u64, position: u64) !u64 {
        if (sequence == 0 or sequence > max_sequence or position > max_position) return error.InvalidDocVersion;
        return (sequence << position_bits) | position;
    }

    /// The version a rebuild gives the `n`th document it indexes, reading
    /// rows at replay sequence `cut`: older than every write after the cut,
    /// unique across the whole rebuild.
    pub fn ofRebuild(cut: u64, n: u64) !u64 {
        const back = n >> position_bits;
        const sequence = @max(cut, 1);
        if (back >= sequence) return error.InvalidDocVersion;
        return try of(sequence - back, n & max_position);
    }

    pub fn deletion(version: u64) u64 {
        return version | delete_flag;
    }

    /// A delete with no write version of its own: whatever version is
    /// current for the key when the delete commits.
    pub const current_deletion: u64 = delete_flag;

    pub fn isDeletion(value: u64) bool {
        return value & delete_flag != 0;
    }

    /// Orders values by when their write happened.
    pub fn order(value: u64) u64 {
        return value & ~delete_flag;
    }

    pub fn coversReplayCopy(current: u64, copy: u64) bool {
        const stored = order(current);
        if (!isDeletion(current)) return sequenceOf(stored) >= sequenceOf(copy);
        return stored >= copy;
    }

    pub fn encode(value: u64) [8]u8 {
        var out: [8]u8 = undefined;
        std.mem.writeInt(u64, &out, value, .big);
        return out;
    }

    pub fn decode(bytes: []const u8) !u64 {
        if (bytes.len != 8) return error.InvalidDocVersion;
        return std.mem.readInt(u64, bytes[0..8], .big);
    }
};

/// One copy published, or one delete, for `key` at `version` (a delete
/// carries `DocVersion.deletion`).
pub const VersionedChange = struct {
    key: []const u8,
    version: u64,
};

pub const dead_namespace = "dead";
pub const l0_namespace = "l0";
const l0_id_flag: u64 = @as(u64, 1) << 63;

/// The writer-snapshot id of the level-0 segment whose first version is
/// `first_version`: never a real segment id (those stay below 2^63).
pub fn l0SegmentId(first_version: u64) u64 {
    return l0_id_flag | first_version;
}

pub fn isL0SegmentId(seg_id: u64) bool {
    return seg_id & l0_id_flag != 0;
}

pub fn l0Key(seg_id: u64) [8]u8 {
    var key: [8]u8 = undefined;
    std.mem.writeInt(u64, &key, seg_id & ~l0_id_flag, .big);
    return key;
}

fn deadKey(high: u32) [4]u8 {
    var key: [4]u8 = undefined;
    std.mem.writeInt(u32, &key, high, .big);
    return key;
}

/// Decides `changes` against each key's current version at `tip`, last
/// writer wins by version, and appends the doc map and dead set mutations to
/// `out` (memory from `a`). `extra_dead` are versions the caller already
/// knows dead (a copied segment's tombstoned copies). The superseded current version, or a copy older
/// than the current one (born dead), is added to the dead set and to
/// `newly_dead`, for the caller to install once the commit is durable.
/// Republishing a version that is already current changes nothing.
pub fn resolveVersionsAlloc(
    a: Allocator,
    tip: native_catalog_backend.TipReader,
    changes: []const VersionedChange,
    extra_dead: []const u64,
    out: *std.ArrayListUnmanaged(native_catalog_backend.Mutation),
    newly_dead: *std.ArrayListUnmanaged(u64),
) !void {
    const docmap = native_catalog_backend.tip_namespace;
    var current = std.StringArrayHashMapUnmanaged(u64).empty;
    var dirty = std.StringArrayHashMapUnmanaged(void).empty;
    const dead_start = newly_dead.items.len;
    for (changes) |change| {
        const existing: ?u64 = current.get(change.key) orelse if (try tip.get(a, docmap, change.key)) |bytes| try DocVersion.decode(bytes) else null;
        // A delete of whatever is current (`DocVersion.current_deletion`):
        // its marker takes the current version's place.
        if (change.version == DocVersion.current_deletion) {
            const value = existing orelse continue;
            if (DocVersion.isDeletion(value)) continue;
            try newly_dead.append(a, value);
            try current.put(a, change.key, DocVersion.deletion(value));
            try dirty.put(a, change.key, {});
            continue;
        }
        if (existing) |value| {
            if (value == change.version) continue;
            if (DocVersion.order(change.version) <= DocVersion.order(value)) {
                if (!DocVersion.isDeletion(change.version)) try newly_dead.append(a, change.version);
                try current.put(a, change.key, value);
                continue;
            }
            if (!DocVersion.isDeletion(value)) try newly_dead.append(a, value);
        }
        try current.put(a, change.key, change.version);
        try dirty.put(a, change.key, {});
    }
    for (dirty.keys()) |key| {
        const value = try a.dupe(u8, &DocVersion.encode(current.get(key).?));
        try out.append(a, .{ .namespace = docmap, .key = key, .value = value });
    }
    try newly_dead.appendSlice(a, extra_dead);
    try stageDeadVersionsAlloc(a, tip, newly_dead.items[dead_start..], .add, out);
}

/// Adds `versions` to, or removes them from, the dead set records at `tip`.
pub fn stageDeadVersionsAlloc(
    a: Allocator,
    tip: native_catalog_backend.TipReader,
    versions: []const u64,
    op: enum { add, remove },
    out: *std.ArrayListUnmanaged(native_catalog_backend.Mutation),
) !void {
    if (versions.len == 0) return;
    const sorted = try a.dupe(u64, versions);
    stable_sort.ids(u64, sorted);
    var i: usize = 0;
    while (i < sorted.len) {
        const high: u32 = @intCast(sorted[i] >> 32);
        const key = try a.dupe(u8, &deadKey(high));
        var bitmap = if (try tip.get(a, dead_namespace, key)) |bytes|
            try roaring.RoaringBitmap.fromBytes(a, bytes)
        else
            roaring.RoaringBitmap.init(a);
        while (i < sorted.len and sorted[i] >> 32 == high) : (i += 1) {
            const low: u32 = @truncate(sorted[i]);
            switch (op) {
                .add => try bitmap.add(low),
                .remove => try bitmap.remove(low),
            }
        }
        if (bitmap.isEmpty()) {
            try out.append(a, .{ .namespace = dead_namespace, .key = key, .is_delete = true });
        } else {
            try out.append(a, .{ .namespace = dead_namespace, .key = key, .value = try bitmap.toBytes(a) });
        }
    }
}

/// The dead set as committed in `txn`'s view, for deriving deletion bitmaps.
pub const DeadVersions = struct {
    alloc: Allocator,
    sets: std.AutoHashMapUnmanaged(u32, roaring.RoaringBitmap) = .empty,

    pub fn load(alloc: Allocator, txn: *PersistentIndex.MainTxn) !DeadVersions {
        var self: DeadVersions = .{ .alloc = alloc };
        errdefer self.deinit();
        var cursor = txn.openCursor(.dead) catch |err| switch (err) {
            error.NotFound => return self,
            else => return err,
        };
        defer cursor.close();
        var entry = try cursor.first();
        while (entry) |item| : (entry = try cursor.next()) {
            if (item.key.len != 4) return error.InvalidDeadVersions;
            const high = std.mem.readInt(u32, item.key[0..4], .big);
            var bitmap = try roaring.RoaringBitmap.fromBytes(alloc, item.value);
            errdefer bitmap.deinit();
            try self.sets.put(alloc, high, bitmap);
        }
        return self;
    }

    pub fn contains(self: *const DeadVersions, version: u64) bool {
        const set = self.sets.getPtr(@intCast(version >> 32)) orelse return false;
        return set.contains(@truncate(version));
    }

    pub fn deinit(self: *DeadVersions) void {
        var it = self.sets.valueIterator();
        while (it.next()) |bitmap| bitmap.deinit();
        self.sets.deinit(self.alloc);
        self.* = undefined;
    }
};

/// A versioned segment's deletion bitmap: every copy whose version is dead,
/// or that has none. Null when nothing in it is deleted.
pub fn derivedDeletionBitmap(alloc: Allocator, reader: *const segment_mod.SegmentReader, dead: *const DeadVersions) !?roaring.RoaringBitmap {
    var bitmap = roaring.RoaringBitmap.init(alloc);
    errdefer bitmap.deinit();
    const versions = (try reader.docVersionsAlloc(alloc)) orelse {
        var local: u32 = 0;
        while (local < reader.doc_count) : (local += 1) try bitmap.add(local);
        return if (bitmap.isEmpty()) blk: {
            bitmap.deinit();
            break :blk null;
        } else bitmap;
    };
    defer alloc.free(versions);
    for (versions, 0..) |version, local| {
        if (version == 0 or dead.contains(version)) try bitmap.add(@intCast(local));
    }
    if (bitmap.isEmpty()) {
        bitmap.deinit();
        return null;
    }
    return bitmap;
}

/// Each published copy of a segment: its stored key and version.
pub fn segmentCopiesAlloc(a: Allocator, segment_bytes: []const u8) ![]VersionedChange {
    var reader = try segment_mod.SegmentReader.init(a, segment_bytes);
    defer reader.deinit();
    return try readerCopiesAlloc(a, &reader);
}

pub fn readerCopiesAlloc(a: Allocator, reader: *const segment_mod.SegmentReader) ![]VersionedChange {
    const versions = (try reader.docVersionsAlloc(a)) orelse return error.MissingDocVersion;
    var copies = try a.alloc(VersionedChange, versions.len);
    var count: usize = 0;
    for (versions, 0..) |version, local| {
        if (version == 0) return error.MissingDocVersion;
        const key = (try reader.storedIdAlloc(a, @intCast(local))) orelse return error.MissingDocVersion;
        copies[count] = .{ .key = key, .version = version };
        count += 1;
    }
    return copies[0..count];
}

fn segmentRangeMetaKey(seg_id: u64) [meta_segment_range_prefix.len + 8]u8 {
    var key: [meta_segment_range_prefix.len + 8]u8 = undefined;
    @memcpy(key[0..meta_segment_range_prefix.len], meta_segment_range_prefix);
    key[meta_segment_range_prefix.len..][0..8].* = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
    return key;
}

pub fn activeSegmentMetaKey(seg_id: u64) [meta_active_segment_prefix.len + 8]u8 {
    var key: [meta_active_segment_prefix.len + 8]u8 = undefined;
    @memcpy(key[0..meta_active_segment_prefix.len], meta_active_segment_prefix);
    key[meta_active_segment_prefix.len..][0..8].* = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
    return key;
}

fn retiredSegmentMetaKey(seg_id: u64) [meta_retired_segment_prefix.len + 8]u8 {
    var key: [meta_retired_segment_prefix.len + 8]u8 = undefined;
    @memcpy(key[0..meta_retired_segment_prefix.len], meta_retired_segment_prefix);
    key[meta_retired_segment_prefix.len..][0..8].* = std.mem.toBytes(std.mem.nativeToBig(u64, seg_id));
    return key;
}

fn isStaleActiveSegmentDataError(err: anyerror) bool {
    return switch (err) {
        error.CorruptInput,
        error.CrcMismatch,
        error.InvalidMagic,
        error.InvalidSegment,
        error.UnsupportedVersion,
        => true,
        else => false,
    };
}

fn extractSegmentKeyRange(alloc: Allocator, segment_bytes: []const u8) !SegmentKeyRange {
    return extractSegmentDataKeyRange(alloc, .{ .heap = @constCast(segment_bytes) });
}

fn extractSegmentDataKeyRange(alloc: Allocator, data: index_mod.SegmentData) !SegmentKeyRange {
    var reader = try data.initReader(alloc);
    defer reader.deinit();

    if (reader.doc_count == 0) return error.EmptySegment;

    if (try reader.storedFieldsOmitted()) {
        const range = (try reader.docKeyRange()) orelse return error.InvalidSegment;
        const min_doc_key = try alloc.dupe(u8, range.min_key);
        errdefer alloc.free(min_doc_key);
        const max_doc_key = try alloc.dupe(u8, range.max_key);
        return .{
            .seg_id = 0,
            .min_doc_key = min_doc_key,
            .max_doc_key = max_doc_key,
        };
    }

    var min_key: ?[]u8 = null;
    errdefer if (min_key) |key| alloc.free(key);
    var max_key: ?[]u8 = null;
    errdefer if (max_key) |key| alloc.free(key);

    var identity_scratch = segment_mod.SegmentReadScratch.init(alloc, 64 * 1024);
    defer identity_scratch.deinit();
    for (0..reader.doc_count) |doc_idx| {
        identity_scratch.reset();
        const stored = .{ .id = (try reader.storedIdScoped(identity_scratch.allocator(), @intCast(doc_idx))) orelse continue };
        if (min_key == null or std.mem.order(u8, stored.id, min_key.?) == .lt) {
            if (min_key) |key| alloc.free(key);
            min_key = try alloc.dupe(u8, stored.id);
        }
        if (max_key == null or std.mem.order(u8, stored.id, max_key.?) == .gt) {
            if (max_key) |key| alloc.free(key);
            max_key = try alloc.dupe(u8, stored.id);
        }
    }

    if (min_key == null or max_key == null) return error.EmptySegment;
    return .{
        .seg_id = 0,
        .min_doc_key = min_key.?,
        .max_doc_key = max_key.?,
    };
}

fn decodeSegmentRange(alloc: Allocator, seg_id: u64, encoded: []const u8) !SegmentKeyRange {
    if (encoded.len < 8) return error.CorruptEnvironment;
    const min_len = std.mem.readInt(u32, encoded[0..4], .little);
    const min_end = 4 + min_len;
    if (min_end + 4 > encoded.len) return error.CorruptEnvironment;
    const max_len = std.mem.readInt(u32, encoded[min_end..][0..4], .little);
    const max_start = min_end + 4;
    const max_end = max_start + max_len;
    if (max_end > encoded.len) return error.CorruptEnvironment;

    return .{
        .seg_id = seg_id,
        .min_doc_key = try alloc.dupe(u8, encoded[4..min_end]),
        .max_doc_key = try alloc.dupe(u8, encoded[max_start..max_end]),
    };
}

fn classifySegmentRange(min_doc_key: []const u8, max_doc_key: []const u8, split_key: []const u8) SegmentSplitClass {
    if (std.mem.order(u8, max_doc_key, split_key) == .lt) return .left_only;
    if (std.mem.order(u8, min_doc_key, split_key) != .lt) return .right_only;
    return .mixed;
}

fn containsSegmentId(segment_ids: []const u64, target: u64) bool {
    for (segment_ids) |seg_id| {
        if (seg_id == target) return true;
    }
    return false;
}

fn freeOwnedSegmentList(alloc: Allocator, segments: [][]u8) void {
    for (segments) |segment| alloc.free(segment);
    if (segments.len > 0) alloc.free(segments);
}

fn mapSegmentFile(path: []const u8) anyerror![]align(std.heap.page_size_min) u8 {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) {
        return error.UnsupportedPlatform;
    }

    const fd = try std.posix.openat(std.posix.AT.FDCWD, path, .{
        .ACCMODE = .RDONLY,
        .CLOEXEC = true,
    }, 0);
    defer _ = std.posix.system.close(fd);

    const len = try fileSizeFromFd(fd);
    if (len == 0) return error.EmptySegment;

    return try std.posix.mmap(
        null,
        len,
        .{ .READ = true },
        .{ .TYPE = .SHARED },
        fd,
        0,
    );
}

fn fileSizeFromFd(fd: std.posix.fd_t) !usize {
    if (builtin.os.tag == .linux) {
        const linux = std.os.linux;
        const empty_path: [*:0]const u8 = "";
        while (true) {
            var statx = std.mem.zeroes(linux.Statx);
            switch (linux.errno(linux.statx(fd, empty_path, linux.AT.EMPTY_PATH, .{ .SIZE = true }, &statx))) {
                .SUCCESS => {
                    if (!statx.mask.SIZE) return error.Unexpected;
                    return @intCast(statx.size);
                },
                .INTR => continue,
                else => return error.Unexpected,
            }
        }
    } else {
        var stat: std.posix.Stat = undefined;
        while (true) {
            const rc = std.posix.system.fstat(fd, &stat);
            switch (std.posix.errno(rc)) {
                .SUCCESS => return @intCast(stat.size),
                .INTR => continue,
                else => return error.Unexpected,
            }
        }
    }
}

// ============================================================================
// Tests
// ============================================================================

const scorer_mod = @import("../search/scorer.zig");

/// Test writes take increasing replay sequences: a segment built later is a
/// newer write of its keys.
var test_write_sequence: u64 = 0;

fn nextTestWriteSequence() u64 {
    test_write_sequence += 1;
    return test_write_sequence;
}

fn buildSimpleSegment(alloc: Allocator, doc_id: []const u8, term: []const u8) ![]u8 {
    return buildVersionedSegment(alloc, &.{.{ .doc_id = doc_id, .term = term, .version = try DocVersion.of(nextTestWriteSequence(), 0) }});
}

const TestDoc = struct { doc_id: []const u8, term: []const u8, version: u64 = 0 };

/// Copies at given versions (a merge output carries its inputs' versions).
fn buildVersionedSegment(alloc: Allocator, docs: []const TestDoc) ![]u8 {
    var inv_builder = inverted_mod.InvertedIndexBuilder.init(alloc, .{});
    defer inv_builder.deinit();
    for (docs, 0..) |doc, i| try inv_builder.addDocument(@intCast(i), &.{.{ .term = doc.term, .freq = 1, .norm = 10 }});
    const inv_data = try inv_builder.build();
    defer alloc.free(inv_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const field_idx = try seg_writer.addField("body");
    try seg_writer.addSection(field_idx, .inverted_text, inv_data);
    const versions = try alloc.alloc(u64, docs.len);
    defer alloc.free(versions);
    for (docs, 0..) |doc, i| {
        try seg_writer.addStoredDoc(doc.doc_id, "{}");
        versions[i] = doc.version;
    }
    try seg_writer.addDocVersions(versions);
    return seg_writer.build();
}

test "tracked empty deletion returns before touching index storage" {
    const alloc = std.testing.allocator;
    var index: PersistentIndex = undefined;
    index.alloc = alloc;

    const delete_infos = try index.deleteByIdsTracked(&.{});
    defer index.freeDeleteInfos(delete_infos);
    try std.testing.expectEqual(@as(usize, 0), delete_infos.len);
}

/// One new write of every doc (later docs newer).
fn buildMultiDocSegment(alloc: Allocator, docs: []const struct { doc_id: []const u8, term: []const u8 }) ![]u8 {
    const sequence = nextTestWriteSequence();
    const versioned = try alloc.alloc(TestDoc, docs.len);
    defer alloc.free(versioned);
    for (docs, 0..) |doc, i| versioned[i] = .{ .doc_id = doc.doc_id, .term = doc.term, .version = try DocVersion.of(sequence, i) };
    return buildVersionedSegment(alloc, versioned);
}

fn buildHighFrequencyKeywordSegmentRange(alloc: Allocator, start: usize, count: usize) ![]u8 {
    const published_count = 4_237;
    var body_builder = inverted_mod.InvertedIndexBuilder.init(alloc, .{});
    defer body_builder.deinit();
    var state_builder = inverted_mod.InvertedIndexBuilder.init(alloc, .{});
    defer state_builder.deinit();

    for (0..count) |local_doc| {
        const doc_num: u32 = @intCast(local_doc);
        const i = start + local_doc;
        try body_builder.addDocument(doc_num, &.{.{ .term = "document", .freq = 1, .norm = 10 }});
        try state_builder.addDocument(doc_num, &.{.{
            .term = if (i < published_count) "published" else "draft",
            .freq = 1,
            .norm = 10,
        }});
    }
    const body_data = try body_builder.build();
    defer alloc.free(body_data);
    const state_data = try state_builder.build();
    defer alloc.free(state_data);

    var seg_writer = segment_mod.SegmentWriter.init(alloc);
    defer seg_writer.deinit();
    const body_field = try seg_writer.addField("body");
    try seg_writer.addSection(body_field, .inverted_text, body_data);
    const state_field = try seg_writer.addField("state");
    try seg_writer.addSection(state_field, .inverted_text, state_data);
    var doc_id_buf: [32]u8 = undefined;
    for (0..count) |local_doc| {
        const i = start + local_doc;
        const doc_id = try std.fmt.bufPrint(&doc_id_buf, "doc:{d}", .{i});
        try seg_writer.addStoredDoc(doc_id, "{}");
    }
    return seg_writer.build();
}

fn buildHighFrequencyKeywordSegment(alloc: Allocator) ![]u8 {
    return buildHighFrequencyKeywordSegmentRange(alloc, 0, 5_000);
}

var persist_tmp_nonce: u64 = 0;

fn persistTmpPath(buf: []u8) [*:0]const u8 {
    const base = "/tmp/antfly-persist-test-";
    var random: [16]u8 = undefined;
    std.testing.io.random(&random);
    const nonce = @atomicRmw(u64, &persist_tmp_nonce, .Add, 1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "{s}{x}-{d}\x00", .{ base, random, nonce }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupPersistDir(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "ordered artifact inventory physical projection seal survives reopen and retires with its generation" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    const options: PersistentIndexOptions = .{ .path = path, .main_backend = .lsm, .wal_backend = .lsm };
    var seal: projection_seal.Seal = .{ .root = 1, .namespace = @splat(1), .generation = 2, .config_hash = 3, .applied_sequence = 4 };
    {
        var idx = try PersistentIndex.open(alloc, options);
        defer idx.close();
        const segment = try buildSimpleSegment(alloc, "doc", "durable");
        defer alloc.free(segment);
        try idx.indexSegment(segment);
        try idx.publishProjectionSeal(seal);
        try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
        var old = seal;
        old.applied_sequence -= 1;
        try idx.publishProjectionSeal(old);
        try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
        var foreign = seal;
        foreign.root += 1;
        try std.testing.expectError(error.ProjectionSealIdentityChanged, idx.publishProjectionSeal(foreign));
        // A completed snapshot can strengthen an already durable replay cut.
        seal.baseline = .{ .boundary = .{ .authority = .{ .namespace = seal.namespace, .epoch = 1, .catalog_digest = @splat(2) }, .replay_sequence = 2 }, .gap_epoch = 0 };
        try idx.publishProjectionSeal(seal);
        try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
        seal.applied_sequence += 1;
        var incremental = seal;
        incremental.baseline = null;
        try idx.publishProjectionSeal(incremental);
    }
    {
        var idx = try PersistentIndex.open(alloc, options);
        defer idx.close();
        try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
        try std.testing.expectEqual(@as(u32, 1), idx.snapshot().liveDocCount());
        const pinned = idx.acquireSnapshot();
        defer pinned.release();
        try idx.resetAllForRebuild();
        try std.testing.expect(try idx.loadProjectionSeal(alloc) == null);
        try std.testing.expectEqual(@as(u32, 1), pinned.liveDocCount());
        try std.testing.expectEqual(@as(u32, 0), idx.snapshot().liveDocCount());
        try idx.sync(true);
    }
    {
        var idx = try PersistentIndex.open(alloc, options);
        defer idx.close();
        try std.testing.expect(try idx.loadProjectionSeal(alloc) == null);
        const segment = try buildSimpleSegment(alloc, "new", "rebuilt");
        defer alloc.free(segment);
        try idx.indexSegment(segment);
        seal.generation += 1;
        try idx.publishProjectionSeal(seal);
        const id = idx.snapshot().segments[0].id;
        try idx.removeSegments(&.{id});
        try std.testing.expect(try idx.loadProjectionSeal(alloc) == null);
    }
}

test "ordered artifact inventory physical projection seal and data remain coherent across modeled crash" {
    const alloc = std.testing.allocator;
    var runtime = storage_sim.Runtime.init(alloc);
    defer runtime.deinit();
    var device_model = storage_sim.ModeledDevice.init(alloc);
    defer device_model.deinit();
    const path: [*:0]const u8 = "/physical-projection-seal-crash";
    const options = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
    var idx = try PersistentIndex.open(alloc, options);
    defer idx.close();
    const segment = try buildSimpleSegment(alloc, "doc", "durable");
    defer alloc.free(segment);
    try idx.indexSegment(segment);
    const seal: projection_seal.Seal = .{ .root = 1, .namespace = @splat(1), .generation = 2, .config_hash = 3, .applied_sequence = 4 };
    try idx.publishProjectionSeal(seal);
    try crashReopenModeledPersistentIndex(alloc, &idx, &device_model, options);
    try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(alloc, idx.snapshot(), "durable"));
    // Failed reset commit must preserve BOTH the physical rows and their
    // certificate. The deletion is not a separate best-effort metadata write.
    try device_model.injectSyncFailureForPathContains("/index/");
    try expectModeledPersistentReplaceError(idx.resetAllForRebuild());
    try crashReopenModeledPersistentIndex(alloc, &idx, &device_model, options);
    try std.testing.expectEqualDeep(seal, (try idx.loadProjectionSeal(alloc)).?);
    try std.testing.expectEqual(@as(u32, 1), idx.snapshot().liveDocCount());
    try idx.resetAllForRebuild();
    try crashReopenModeledPersistentIndex(alloc, &idx, &device_model, options);
    try std.testing.expect(try idx.loadProjectionSeal(alloc) == null);
    try std.testing.expectEqual(@as(u32, 0), idx.snapshot().liveDocCount());
}

test "persistent independent indexes publish while another owner is locked" {
    const alloc = std.testing.allocator;
    var first_path_buf: [256]u8 = undefined;
    const first_path = persistTmpPath(&first_path_buf);
    defer cleanupPersistDir(first_path);
    var second_path_buf: [256]u8 = undefined;
    const second_path = persistTmpPath(&second_path_buf);
    defer cleanupPersistDir(second_path);
    var first = try PersistentIndex.open(alloc, .{ .path = first_path });
    defer first.close();

    // A contended second owner releases the first so a regression fails an
    // assertion instead of hanging. Neither open nor publication may wait.
    const Probe = struct {
        first: *PersistentIndex,
        first_locked: bool = true,
        waits: usize = 0,

        fn wait(ptr: ?*anyopaque, _: *const u32, _: u32) void {
            const self: *@This() = @ptrCast(@alignCast(ptr.?));
            self.waits += 1;
            if (self.first_locked) {
                self.first_locked = false;
                self.first.unlockStorage();
            }
        }

        fn wake(_: ?*anyopaque, _: *const u32, _: u32) void {}
    };
    var probe = Probe{ .first = &first };
    var vtable = std.testing.io.vtable.*;
    vtable.futexWaitUncancelable = Probe.wait;
    vtable.futexWake = Probe.wake;
    const io: std.Io = .{ .userdata = &probe, .vtable = &vtable };
    first.lockStorage();
    defer if (probe.first_locked) first.unlockStorage();
    var second = try PersistentIndex.open(alloc, .{ .path = second_path, .io = io });
    defer second.close();
    const segment = try buildSimpleSegment(alloc, "doc1", "hello");
    defer alloc.free(segment);
    try second.indexSegment(segment);
    try second.writeGenerationMetadata("independent", "published");
    const value = (try second.readGenerationMetadataAlloc(alloc, "independent")).?;
    defer alloc.free(value);
    try std.testing.expectEqualStrings("published", value);
    try std.testing.expectEqual(@as(usize, 0), probe.waits);
    try std.testing.expect(probe.first_locked);
}

test "persistent index write and read" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const seg = try buildSimpleSegment(alloc, "doc1", "hello");
        defer alloc.free(seg);
        try pi.indexSegment(seg);

        const snap = pi.snapshot();
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
    }
}

test "persistent index reopen recovery" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    // Write data
    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const seg1 = try buildSimpleSegment(alloc, "doc1", "hello");
        defer alloc.free(seg1);
        try pi.indexSegment(seg1);

        const seg2 = try buildSimpleSegment(alloc, "doc2", "world");
        defer alloc.free(seg2);
        try pi.indexSegment(seg2);

        try std.testing.expectEqual(@as(u32, 2), pi.snapshot().liveDocCount());
    }

    // Reopen and verify data survived
    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        try std.testing.expectEqual(@as(u32, 2), pi.snapshot().liveDocCount());

        // Verify search works
        const snap = pi.snapshot();
        const results = try snap.search(alloc, "body", &.{"hello"}, 10);
        defer alloc.free(results.hits);
        try std.testing.expect(results.hits.len >= 1);
    }
}

test "persistent index keeps high-frequency keyword postings across two read-only restarts" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const segment = try buildHighFrequencyKeywordSegment(alloc);
    defer alloc.free(segment);
    {
        var index = try PersistentIndex.open(alloc, .{ .path = path, .main_backend = .lsm });
        defer index.close();
        try index.indexSegment(segment);
        try index.syncMain(true);
        const snapshot = index.snapshot();
        const published = try snapshot.search(alloc, "state", &.{"published"}, 5_000);
        defer alloc.free(published.hits);
        try std.testing.expectEqual(@as(u32, 4_237), published.total_count);
    }

    // Neither recovery opens writes nor re-indexes the documents. Each cycle
    // must rebuild the reader directly from the durable posting representation.
    for (0..2) |_| {
        var reopened = try PersistentIndex.open(alloc, .{
            .path = path,
            .main_backend = .lsm,
            .read_only = true,
        });
        defer reopened.close();
        const snapshot = reopened.snapshot();
        const published = try snapshot.search(alloc, "state", &.{"published"}, 5_000);
        defer alloc.free(published.hits);
        try std.testing.expectEqual(@as(u32, 4_237), published.total_count);
        const draft = try snapshot.search(alloc, "state", &.{"draft"}, 5_000);
        defer alloc.free(draft.hits);
        try std.testing.expectEqual(@as(u32, 763), draft.total_count);
        const unfiltered = try snapshot.search(alloc, "body", &.{"document"}, 5_000);
        defer alloc.free(unfiltered.hits);
        try std.testing.expectEqual(@as(u32, 5_000), unfiltered.total_count);
        try std.testing.expectEqual(@as(u32, 5_000), snapshot.liveDocCount());
    }
}

test "persistent index keeps high-frequency keyword postings across many segments on restart" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var index = try PersistentIndex.open(alloc, .{ .path = path, .main_backend = .lsm });
        defer index.close();
        for (0..10) |batch| {
            const segment = try buildHighFrequencyKeywordSegmentRange(alloc, batch * 500, 500);
            defer alloc.free(segment);
            try index.indexSegment(segment);
        }
        try index.syncMain(true);
    }

    var reopened = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .lsm,
        .read_only = true,
    });
    defer reopened.close();
    const snapshot = reopened.snapshot();
    const published = try snapshot.search(alloc, "state", &.{"published"}, 5_000);
    defer alloc.free(published.hits);
    try std.testing.expectEqual(@as(u32, 4_237), published.total_count);
    const draft = try snapshot.search(alloc, "state", &.{"draft"}, 5_000);
    defer alloc.free(draft.hits);
    try std.testing.expectEqual(@as(u32, 763), draft.total_count);
}

test "persistent segment-file publication does not append to WAL" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{
        .path = path,
        .wal_group_commit_window_ns = 5 * std.time.ns_per_ms,
        .wal_group_commit_max_requests = 4,
    });
    defer pi.close();

    const seg = try buildSimpleSegment(alloc, "doc1", "hello");
    defer alloc.free(seg);
    try pi.indexSegment(seg);

    const stats = pi.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 0), stats.wal.logical_entries);
    try std.testing.expectEqual(@as(u64, 0), stats.wal.physical_commits);
    try std.testing.expect(stats.main_commit == null);
}

test "persistent index persists segment key ranges across reopen" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const seg_a = try buildSimpleSegment(alloc, "doc:c", "alpha");
        defer alloc.free(seg_a);
        try pi.indexSegment(seg_a);

        const seg_b = try buildMultiDocSegment(alloc, &.{
            .{ .doc_id = "doc:m", .term = "middle" },
            .{ .doc_id = "doc:z", .term = "omega" },
        });
        defer alloc.free(seg_b);
        try pi.indexSegment(seg_b);

        const ranges = try pi.activeSegmentRanges(alloc);
        defer {
            for (ranges) |*range| range.deinit(alloc);
            alloc.free(ranges);
        }
        try std.testing.expectEqual(@as(usize, 2), ranges.len);
        try std.testing.expectEqualStrings("doc:c", ranges[0].min_doc_key);
        try std.testing.expectEqualStrings("doc:c", ranges[0].max_doc_key);
        try std.testing.expectEqualStrings("doc:m", ranges[1].min_doc_key);
        try std.testing.expectEqualStrings("doc:z", ranges[1].max_doc_key);
    }

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const ranges = try pi.activeSegmentRanges(alloc);
        defer {
            for (ranges) |*range| range.deinit(alloc);
            alloc.free(ranges);
        }
        try std.testing.expectEqual(@as(usize, 2), ranges.len);
        try std.testing.expectEqualStrings("doc:c", ranges[0].min_doc_key);
        try std.testing.expectEqualStrings("doc:c", ranges[0].max_doc_key);
        try std.testing.expectEqualStrings("doc:m", ranges[1].min_doc_key);
        try std.testing.expectEqualStrings("doc:z", ranges[1].max_doc_key);
    }
}

test "native segment publication admits writer and mmap before creating output" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    const path_span = std.mem.span(path);
    defer cleanupPersistDir(path);

    var pool = storage_io.NativeStoragePool.initWithCapacityForTest(alloc, 4);
    defer pool.deinit();
    var store = try SegmentFileStore.open(alloc, path_span, null, true, .threaded, &pool);
    defer store.close();

    const lock_path_a = try std.fmt.allocPrint(alloc, "{s}/publication-a.lock", .{path_span});
    defer alloc.free(lock_path_a);
    const lock_path_b = try std.fmt.allocPrint(alloc, "{s}/publication-b.lock", .{path_span});
    defer alloc.free(lock_path_b);
    var lock_a = try storage_io.openNativePathLockFileWithPool(alloc, lock_path_a, .{ .create_if_missing = true }, &pool);
    var lock_a_active = true;
    defer if (lock_a_active) lock_a.close();
    var lock_b = try storage_io.openNativePathLockFileWithPool(alloc, lock_path_b, .{ .create_if_missing = true }, &pool);
    var lock_b_active = true;
    defer if (lock_b_active) lock_b.close();

    // Two lifetime descriptors leave no safe two-slot publication window.
    // Admission must fail before the atomic writer creates the segment file.
    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        store.publish(1, "not published"),
    );

    lock_b.close();
    lock_b_active = false;
    lock_a.close();
    lock_a_active = false;

    const segment_path = try store.pathAlloc(1);
    defer alloc.free(segment_path);
    try std.testing.expectError(
        error.FileNotFound,
        store.storage.readFileAlloc(alloc, segment_path, 64),
    );

    // With the two-slot window available, the writer consumes one reservation
    // and mmap uses the other without any intervening admission request.
    var published = try store.publish(2, "published");
    try std.testing.expectEqualStrings("published", published.bytes());
    published.deinit(alloc);
    store.delete(2);

    // A failure after atomic rename is still owned by this unpublished
    // operation. Empty files deterministically fail mmap validation and must
    // not remain as orphan segment artifacts.
    try std.testing.expectError(error.EmptySegment, store.publish(3, ""));
    const empty_segment_path = try store.pathAlloc(3);
    defer alloc.free(empty_segment_path);
    try std.testing.expectError(
        error.FileNotFound,
        store.storage.readFileAlloc(alloc, empty_segment_path, 64),
    );
}

test "native sink publication admits writer and mmap before invoking builder" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    const path_span = std.mem.span(path);
    defer cleanupPersistDir(path);

    var pool = storage_io.NativeStoragePool.initWithCapacityForTest(alloc, 16);
    defer pool.deinit();
    var pi = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_lsm_options = .{ .flush_threshold = 1, .native_storage_pool = &pool },
        .wal_lsm_options = .{ .native_storage_pool = &pool },
    });
    defer pi.close();

    var locks = std.ArrayListUnmanaged(storage_io.NativePathLockFile).empty;
    defer {
        for (locks.items) |*lock| lock.close();
        locks.deinit(alloc);
    }
    var exhausted = false;
    for (0..32) |i| {
        const lock_path = try std.fmt.allocPrint(alloc, "{s}/sink-admission-{d}.lock", .{ path_span, i });
        defer alloc.free(lock_path);
        var lock = storage_io.openNativePathLockFileWithPool(alloc, lock_path, .{ .create_if_missing = true }, &pool) catch |err| switch (err) {
            error.PersistentDescriptorAdmissionExhausted => {
                exhausted = true;
                break;
            },
            else => return err,
        };
        locks.append(alloc, lock) catch |err| {
            lock.close();
            return err;
        };
    }
    try std.testing.expect(exhausted);

    const segment = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(segment);
    const CopyBuilder = struct {
        bytes: []const u8,
        calls: *usize,

        fn build(ptr: *anyopaque, sink: *segment_mod.SegmentSink) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls.* += 1;
            try sink.appendSlice(self.bytes);
        }
    };
    var calls: usize = 0;
    var builder = CopyBuilder{ .bytes = segment, .calls = &calls };
    try std.testing.expectError(
        error.PersistentDescriptorAdmissionExhausted,
        pi.indexSegmentFromSinkBuilder(&builder, CopyBuilder.build),
    );
    try std.testing.expectEqual(@as(usize, 0), calls);

    for (locks.items) |*lock| lock.close();
    locks.clearRetainingCapacity();

    try std.testing.expectEqual(segment.len, try pi.indexSegmentFromSinkBuilder(&builder, CopyBuilder.build));
    try std.testing.expectEqual(@as(usize, 1), calls);
    try std.testing.expectEqual(@as(u32, 1), pi.snapshot().liveDocCount());
}

test "retired segment cleanup keeps release and publication independent of blocked unlink" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try PersistentIndex.open(a, .{ .path = path });
    defer pi.close();
    const deleter = pi.retired_segment_file_deleter.?;
    const bytes = try buildSimpleSegment(a, "doc:a", "alpha");
    defer a.free(bytes);
    try pi.indexSegment(bytes);
    const held = try pi.writer.acquireStatementSnapshot();
    var pinned = true;
    defer if (pinned) held.release();
    try pi.removeSegments(&.{1});
    try std.testing.expectEqual(@as(usize, 0), pi.readyRetirements());
    const Release = struct {
        snapshot: @TypeOf(held),
        done: std.Io.Event = .unset,
        fn run(self: *@This()) void {
            self.snapshot.release();
            self.done.set(std.testing.io);
        }
    };
    var release = Release{ .snapshot = held };
    {
        // A maintenance consumer owns both locks while an unlink is stuck.
        try std.testing.expect(deleter.drain_mu.tryLock());
        defer deleter.drain_mu.unlock();
        try std.testing.expect(deleter.delete_mu.tryLock());
        var locked = true;
        defer if (locked) deleter.delete_mu.unlock();
        const thread = try std.Thread.spawn(.{}, Release.run, .{&release});
        pinned = false;
        defer thread.join();
        defer {
            deleter.delete_mu.unlock();
            locked = false;
        }
        try release.done.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(3), .clock = .awake } });
        try std.testing.expectEqual(@as(usize, 1), pi.readyRetirements());
        try pi.indexSegment(bytes);
    }
    try std.testing.expect(pi.readyLsmMaintenanceScoreBestEffort(false) != 0);
    try std.testing.expect(try pi.runLsmMaintenanceStepBestEffort(false));
    try std.testing.expectEqual(@as(usize, 0), pi.readyRetirements());
    try std.testing.expect(deleter.completed_positions.contains(1));
    try std.testing.expectEqual(@as(u32, 1), pi.snapshot().liveDocCount());
}

test "retired segment cleanup bounds each drain and fences disarmed work" {
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try PersistentIndex.open(a, .{ .path = path });
    defer pi.close();
    const deleter = pi.retired_segment_file_deleter orelse return error.SkipZigTest;
    const cap = RetiredSegmentFileDeleter.ready_capacity;
    try RetiredSegmentFileDeleter.reserve(deleter, cap + 2);
    for (0..cap + 1) |i| RetiredSegmentFileDeleter.delete(deleter, 1000 + i);
    try std.testing.expectEqual(@as(usize, cap + 1), pi.readyRetirements());
    try std.testing.expect(pi.runRetirementStep());
    try std.testing.expectEqual(@as(usize, cap + 1 - RetiredSegmentFileDeleter.ready_per_boundary), pi.readyRetirements());
    deleter.disarm();
    RetiredSegmentFileDeleter.delete(deleter, 99);
    try std.testing.expectEqual(@as(usize, 0), pi.readyRetirements());
    try std.testing.expect(!pi.runRetirementStep());
}

test "retired segment cleanup returns reservations on allocation failure and abort" {
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try PersistentIndex.open(a, .{ .path = path });
    defer pi.close();
    const deleter = pi.retired_segment_file_deleter orelse return error.SkipZigTest;
    const bytes = try buildSimpleSegment(a, "doc:a", "alpha");
    defer a.free(bytes);
    try pi.indexSegment(bytes);
    {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        deleter.allocator = failing.allocator();
        defer deleter.allocator = a;
        try std.testing.expectError(error.OutOfMemory, pi.writer.prepareSegmentsManyData(&.{1}, &.{}));
    }
    try std.testing.expectEqual(@as(usize, 0), deleter.reserved);
    var prepared = try pi.writer.prepareSegmentsManyData(&.{1}, &.{});
    try std.testing.expectEqual(@as(usize, 1), deleter.reserved);
    prepared.abort();
    try std.testing.expectEqual(@as(usize, 0), deleter.reserved);
    try std.testing.expectEqual(@as(usize, 0), pi.readyRetirements());
    try std.testing.expectEqual(@as(u32, 1), pi.snapshot().liveDocCount());
}

test "retired segment cleanup drains multi-page reset while a slow reader retains an unrelated pin" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try PersistentIndex.open(a, .{ .path = path });
    defer pi.close();
    const bytes = try buildSimpleSegment(a, "doc:a", "alpha");
    defer a.free(bytes);
    try pi.indexSegment(bytes);
    const old = try pi.segment_files.?.pathAlloc(1);
    defer a.free(old);
    const cap = RetiredSegmentFileDeleter.ready_capacity;
    const last = try pi.segment_files.?.pathAlloc(cap + 2);
    defer a.free(last);
    const deleter = pi.retired_segment_file_deleter.?;
    {
        const held = try pi.writer.acquireStatementSnapshot();
        defer held.release();
        for (0..cap + 1) |_| try pi.indexSegment(bytes);
        try pi.resetAllForRebuild();
        try std.testing.expectEqual(@as(usize, 1), deleter.reserved);
        try std.testing.expectEqual(@as(usize, cap + 1), pi.readyRetirements());
        _ = try deleter.storage.fileSize(last);
        while (pi.runRetirementStep()) {}
        try std.testing.expectError(error.FileNotFound, deleter.storage.fileSize(last));
        try std.testing.expectEqual(@as(u32, 1), held.liveDocCount());
        _ = try deleter.storage.fileSize(old);
    }
    try std.testing.expectEqual(@as(usize, 0), deleter.reserved);
    try std.testing.expect(pi.runRetirementStep());
    try std.testing.expectEqual(@as(usize, cap), deleter.available);
    try std.testing.expectError(error.FileNotFound, deleter.storage.fileSize(old));
    pi.lockStorage();
    defer pi.unlockStorage();
    for (0..(cap + 2) / RetiredSegmentFileDeleter.completed_markers_per_boundary + 1) |_| pi.flushCompletedRetirementMarkersLocked();
    var txn = try pi.beginReadMainTxn();
    defer txn.abort();
    const marker = retiredSegmentMetaKey(1);
    try std.testing.expectError(error.NotFound, txn.get(.meta, &marker));
}

test "retired segment cleanup outlives persistent index close" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    var pi_active = true;
    defer if (pi_active) pi.close();

    const seg_a = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg_a);
    try pi.indexSegment(seg_a);
    const seg_b = try buildSimpleSegment(alloc, "doc:b", "beta");
    defer alloc.free(seg_b);
    try pi.indexSegment(seg_b);

    const held = pi.acquireSnapshot();
    var held_active = true;
    defer if (held_active) held.release();

    const merged = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha" },
        .{ .doc_id = "doc:b", .term = "beta" },
    });
    defer alloc.free(merged);
    try pi.replaceSegments(&.{ 1, 2 }, merged);

    const retired_path_a = try pi.segment_files.?.pathAlloc(1);
    defer alloc.free(retired_path_a);
    const retired_path_b = try pi.segment_files.?.pathAlloc(2);
    defer alloc.free(retired_path_b);

    pi.close();
    pi_active = false;

    var verifier = try storage_io.NativeStorage.init(alloc, .threaded);
    defer verifier.deinit();
    const pinned = try verifier.storage().readFileAlloc(alloc, retired_path_a, std.math.maxInt(usize));
    alloc.free(pinned);

    held.release();
    held_active = false;
    try std.testing.expectError(
        error.FileNotFound,
        verifier.storage().readFileAlloc(alloc, retired_path_a, 64),
    );
    try std.testing.expectError(
        error.FileNotFound,
        verifier.storage().readFileAlloc(alloc, retired_path_b, 64),
    );
}

test "retired segment cleanup bounds maintenance work per publication boundary" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;

    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    defer pi.close();
    const deleter = pi.retired_segment_file_deleter orelse return error.TestUnexpectedResult;

    const queued = RetiredSegmentFileDeleter.retry_attempts_per_boundary * 3;
    for (0..queued) |offset| try deleter.enqueueRetry(10_000 + @as(u64, @intCast(offset)));

    deleter.retryFailedDeletes();
    {
        platform_sync.lockYielding(&deleter.delete_mu);
        defer deleter.delete_mu.unlock();
        try std.testing.expectEqual(RetiredSegmentFileDeleter.retry_attempts_per_boundary, deleter.completed_ids.items.len);
        try std.testing.expectEqual(queued - RetiredSegmentFileDeleter.retry_attempts_per_boundary, deleter.retry_entries.items.len);
        try std.testing.expectEqual(@as(u64, RetiredSegmentFileDeleter.retry_attempts_per_boundary), deleter.retry_attempts);
        try std.testing.expectEqual(deleter.completed_ids.items.len, deleter.completed_positions.count());
        try std.testing.expectEqual(deleter.retry_entries.items.len, deleter.retry_positions.count());
        for (deleter.retry_entries.items) |*entry| entry.next_attempt_ns = std.math.maxInt(u64);
    }
    deleter.retryFailedDeletes();
    try std.testing.expectEqual(@as(u64, RetiredSegmentFileDeleter.retry_attempts_per_boundary), deleter.retry_attempts);

    for (0..RetiredSegmentFileDeleter.completed_markers_per_boundary + 3) |offset| {
        try deleter.completeWithoutDelete(20_000 + @as(u64, @intCast(offset)));
    }
    const completed_snapshot = try deleter.snapshotCompletedIds(alloc, RetiredSegmentFileDeleter.completed_markers_per_boundary);
    defer alloc.free(completed_snapshot);
    try std.testing.expectEqual(RetiredSegmentFileDeleter.completed_markers_per_boundary, completed_snapshot.len);
}

test "persistent index replaceSegments updates segment key range metadata" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    defer pi.close();

    const seg_a = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg_a);
    try pi.indexSegment(seg_a);

    const seg_b = try buildSimpleSegment(alloc, "doc:z", "omega");
    defer alloc.free(seg_b);
    try pi.indexSegment(seg_b);

    const merged = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha" },
        .{ .doc_id = "doc:z", .term = "omega" },
    });
    defer alloc.free(merged);
    try pi.replaceSegments(&.{ 1, 2 }, merged);

    const ranges = try pi.activeSegmentRanges(alloc);
    defer {
        for (ranges) |*range| range.deinit(alloc);
        alloc.free(ranges);
    }
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqual(@as(u64, 3), ranges[0].seg_id);
    try std.testing.expectEqualStrings("doc:a", ranges[0].min_doc_key);
    try std.testing.expectEqualStrings("doc:z", ranges[0].max_doc_key);
}

test "persistent index replaceSegmentsIfActiveManyOwned publishes bounded merge outputs atomically" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    defer pi.close();

    const seg_a = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg_a);
    try pi.indexSegment(seg_a);

    const seg_b = try buildSimpleSegment(alloc, "doc:z", "omega");
    defer alloc.free(seg_b);
    try pi.indexSegment(seg_b);

    const replacements = try alloc.alloc([]u8, 2);
    replacements[0] = try buildSimpleSegment(alloc, "doc:a", "alpha");
    replacements[1] = try buildSimpleSegment(alloc, "doc:z", "omega");
    const applied = try pi.replaceSegmentsIfActiveManyOwned(&.{ 1, 2 }, replacements);
    try std.testing.expect(applied);

    const snap = pi.snapshot();
    try std.testing.expectEqual(@as(usize, 2), snap.segments.len);
    try std.testing.expectEqual(@as(u64, 3), snap.segments[0].id);
    try std.testing.expectEqual(@as(u64, 4), snap.segments[1].id);

    const ranges = try pi.activeSegmentRanges(alloc);
    defer {
        for (ranges) |*range| range.deinit(alloc);
        alloc.free(ranges);
    }
    try std.testing.expectEqual(@as(usize, 2), ranges.len);
    try std.testing.expectEqualStrings("doc:a", ranges[0].min_doc_key);
    try std.testing.expectEqualStrings("doc:z", ranges[1].min_doc_key);
}

test "persistent budgeted merge publication consumes input when id staging is denied" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    defer pi.close();

    const source = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(source);
    try pi.indexSegment(source);

    var failing = std.testing.FailingAllocator.init(alloc, .{});
    const scratch_alloc = failing.allocator();
    const replacements = try scratch_alloc.alloc([]u8, 1);
    replacements[0] = try scratch_alloc.dupe(u8, source);
    failing.fail_index = failing.alloc_index;

    try std.testing.expectError(
        error.OutOfMemory,
        pi.replaceSegmentsIfActiveManyOwnedWithDeletesAndScratch(
            scratch_alloc,
            &.{1},
            replacements,
            null,
        ),
    );
    try std.testing.expect(failing.has_induced_failure);
}

test "persistent merge replacement carries deletion bitmap across reopen" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const seg_a = try buildSimpleSegment(alloc, "doc:a", "alpha");
        defer alloc.free(seg_a);
        try pi.indexSegment(seg_a);

        const seg_b = try buildSimpleSegment(alloc, "doc:b", "beta");
        defer alloc.free(seg_b);
        try pi.indexSegment(seg_b);

        const replacements = try alloc.alloc([]u8, 1);
        replacements[0] = try buildMultiDocSegment(alloc, &.{
            .{ .doc_id = "doc:a", .term = "alpha" },
            .{ .doc_id = "doc:b", .term = "beta" },
        });
        var deleted = roaring.RoaringBitmap.init(alloc);
        defer deleted.deinit();
        try deleted.add(1);
        const replacement_deleted = [_]?roaring.RoaringBitmap{deleted};

        try std.testing.expect(try pi.replaceSegmentsIfActiveManyOwnedWithDeletes(
            &.{ 1, 2 },
            replacements,
            &replacement_deleted,
        ));
        try std.testing.expectEqual(@as(u64, 1), pi.snapshot().liveDocCount());
    }

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const snap = pi.snapshot();
        try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
        try std.testing.expectEqual(@as(u64, 1), snap.liveDocCount());
        try std.testing.expect(snap.segments[0].shared.deleted.?.contains(1));
    }
}

/// An in-memory native catalog for tests: one scope, shared by every index
/// opened on it, so a second index acts as another process.
pub const InlinePublicationTestSink = struct {
    entries: std.ArrayListUnmanaged(native_catalog_backend.Entry) = .empty,
    allocator: Allocator,

    require_merge_resolution_first: bool = false,
    merge_inputs: ?[]const []u8 = null,
    full_loads: usize = 0,
    /// A change history, like Lite's redo log: each record a commit
    /// changed, with its sequence and the handle that wrote it (0: another
    /// process). Kept only once a `Feed` sink is taken.
    changes: std.ArrayListUnmanaged(struct { sequence: u64, origin: u32, namespace: ?[]u8, key: []u8 }) = .empty,
    sequence: u64 = 0,
    reclaimed_through: u64 = 0,
    writing_origin: u32 = 0,
    feeds: bool = false,

    /// One writer's handle on a sink with a change history.
    pub const Feed = struct {
        sink: *InlinePublicationTestSink,
        origin: u32,

        pub fn catalogSink(self: *Feed) NativeCatalogSink {
            self.sink.feeds = true;
            return .{
                .ptr = self,
                .submit = feedSubmit,
                .loadAllAlloc = feedLoadAll,
                .loadOneAlloc = feedLoadOne,
                .loadTipAlloc = feedLoadTip,
                .resolves = true,
                .committedSequence = feedCommitted,
                .changesSince = feedChanges,
            };
        }

        fn of(ptr: *anyopaque) *InlinePublicationTestSink {
            const self: *Feed = @ptrCast(@alignCast(ptr));
            return self.sink;
        }

        fn feedSubmit(ptr: *anyopaque, scope: []const u8, mutations: []const native_catalog_backend.Mutation, durable: bool) anyerror!void {
            const self: *Feed = @ptrCast(@alignCast(ptr));
            self.sink.writing_origin = self.origin;
            defer self.sink.writing_origin = 0;
            try resolvingSubmit(self.sink, scope, mutations, durable);
        }

        fn feedLoadAll(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
            return loadAllAlloc(of(ptr), allocator, scope);
        }

        fn feedLoadOne(ptr: *anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
            return loadOneAlloc(of(ptr), allocator, scope, namespace, key);
        }

        fn feedLoadTip(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
            return loadTipAlloc(of(ptr), allocator, scope);
        }

        fn feedCommitted(ptr: *anyopaque) u64 {
            return of(ptr).sequence;
        }

        /// Values are read as the keys are listed: one cut, as in Lite.
        fn feedChanges(ptr: *anyopaque, allocator: Allocator, scope: []const u8, since: u64) anyerror!?native_catalog_backend.Changes {
            const self: *Feed = @ptrCast(@alignCast(ptr));
            const feed = self.sink;
            if (feed.reclaimed_through > since) return null;
            var out = std.ArrayListUnmanaged(native_catalog_backend.Mutation).empty;
            for (feed.changes.items) |change| {
                if (change.sequence <= since or change.origin == self.origin) continue;
                const seen = for (out.items) |listed| {
                    if (std.mem.eql(u8, listed.key, change.key) and std.meta.eql(listed.namespace == null, change.namespace == null) and
                        (change.namespace == null or std.mem.eql(u8, listed.namespace.?, change.namespace.?))) break true;
                } else false;
                if (seen) continue;
                const value = try loadOneAlloc(feed, allocator, scope, change.namespace, change.key);
                try out.append(allocator, .{ .namespace = change.namespace, .key = change.key, .value = value orelse "", .is_delete = value == null });
            }
            return .{ .through = feed.sequence, .mutations = try out.toOwnedSlice(allocator) };
        }
    };

    fn findIndex(self: *@This(), namespace: ?[]const u8, key: []const u8) ?usize {
        for (self.entries.items, 0..) |e, i| {
            const ns_match = (e.namespace == null and namespace == null) or
                (e.namespace != null and namespace != null and std.mem.eql(u8, e.namespace.?, namespace.?));
            if (ns_match and std.mem.eql(u8, e.key, key)) return i;
        }
        return null;
    }

    fn submit(ptr: *anyopaque, scope: []const u8, mutations: []const native_catalog_backend.Mutation, durable: bool) anyerror!void {
        _ = scope;
        _ = durable;
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.feeds and mutations.len != 0) {
            self.sequence += 1;
            for (mutations) |m| try self.changes.append(self.allocator, .{
                .sequence = self.sequence,
                .origin = self.writing_origin,
                .namespace = if (m.namespace) |n| try self.allocator.dupe(u8, n) else null,
                .key = try self.allocator.dupe(u8, m.key),
            });
        }
        for (mutations) |m| {
            if (m.is_delete) {
                if (self.findIndex(m.namespace, m.key)) |i| {
                    const removed = self.entries.swapRemove(i);
                    if (removed.namespace) |n| self.allocator.free(n);
                    self.allocator.free(removed.key);
                    self.allocator.free(removed.value);
                }
                continue;
            }
            if (self.findIndex(m.namespace, m.key)) |i| {
                self.allocator.free(self.entries.items[i].value);
                self.entries.items[i].value = try self.allocator.dupe(u8, m.value);
                continue;
            }
            try self.entries.append(self.allocator, .{
                .namespace = if (m.namespace) |n| try self.allocator.dupe(u8, n) else null,
                .key = try self.allocator.dupe(u8, m.key),
                .value = try self.allocator.dupe(u8, m.value),
            });
        }
    }

    /// Caller-owned copies, as the `Sink.loadAllAlloc` contract says.
    fn loadAllAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
        _ = scope;
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.full_loads += 1;
        const out = try allocator.alloc(native_catalog_backend.Entry, self.entries.items.len);
        for (self.entries.items, out) |e, *copy| copy.* = .{
            .namespace = if (e.namespace) |n| try allocator.dupe(u8, n) else null,
            .key = try allocator.dupe(u8, e.key),
            .value = try allocator.dupe(u8, e.value),
        };
        return out;
    }

    fn sink(self: *@This()) NativeCatalogSink {
        return .{ .ptr = self, .submit = submit, .loadAllAlloc = loadAllAlloc };
    }

    /// Like Lite's sink: the doc map is read from the "file" (these entries),
    /// never mirrored.
    fn tipSink(self: *@This()) NativeCatalogSink {
        return .{ .ptr = self, .submit = submit, .loadAllAlloc = loadAllAlloc, .loadOneAlloc = loadOneAlloc, .loadTipAlloc = loadTipAlloc };
    }

    fn loadOneAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
        _ = scope;
        const self: *@This() = @ptrCast(@alignCast(ptr));
        const i = self.findIndex(namespace, key) orelse return null;
        return try allocator.dupe(u8, self.entries.items[i].value);
    }

    /// Like Lite's sink, and resolves each commit's resolvers against these
    /// entries (the "file") as it applies them.
    pub fn resolvingSink(self: *@This()) NativeCatalogSink {
        return .{ .ptr = self, .submit = resolvingSubmit, .loadAllAlloc = loadAllAlloc, .loadOneAlloc = loadOneAlloc, .loadTipAlloc = loadTipAlloc, .resolves = true };
    }

    fn resolvingSubmit(ptr: *anyopaque, scope: []const u8, mutations: []const native_catalog_backend.Mutation, durable: bool) anyerror!void {
        const receiver: *@This() = @ptrCast(@alignCast(ptr));
        if (receiver.merge_inputs) |inputs| {
            for (inputs) |bytes| if (bytes.len != 0) return error.MergeScratchStillHeld;
        }
        if (receiver.require_merge_resolution_first) {
            for (mutations, 0..) |mutation, ordinal| {
                if (native_catalog_backend.isResolution(mutation.namespace) and ordinal != 0)
                    return error.OutOfOrderMergeResolution;
            }
        }
        for (mutations) |m| {
            if (native_catalog_backend.isResolution(m.namespace)) {
                const resolver = try native_catalog_backend.resolverOf(m);
                try resolver.run(.{ .ptr = ptr, .getFn = tipGet });
                try submit(ptr, scope, resolver.outputs.items, durable);
                continue;
            }
            try submit(ptr, scope, &.{m}, durable);
        }
    }

    fn tipGet(ptr: *anyopaque, allocator: Allocator, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
        return loadOneAlloc(ptr, allocator, "", namespace, key);
    }

    /// A commit by another process, straight to the "file".
    pub fn foreignPut(self: *@This(), namespace: []const u8, key: []const u8, value: []const u8) !void {
        try submit(self, "", &.{.{ .namespace = namespace, .key = key, .value = value }}, true);
    }

    fn foreignDelete(self: *@This(), namespace: []const u8, key: []const u8) !void {
        try submit(self, "", &.{.{ .namespace = namespace, .key = key, .is_delete = true }}, true);
    }

    fn segmentCounter(self: *@This()) !u64 {
        const i = self.findIndex("meta", meta_next_seg_id) orelse return 0;
        return try PersistentIndex.decodeNextSegmentId(self.entries.items[i].value);
    }

    fn docVersion(self: *@This(), key: []const u8) !?u64 {
        const i = self.findIndex(native_catalog_backend.tip_namespace, key) orelse return null;
        return try DocVersion.decode(self.entries.items[i].value);
    }

    fn isDead(self: *@This(), version: u64) !bool {
        const key = deadKey(@intCast(version >> 32));
        const i = self.findIndex(dead_namespace, &key) orelse return false;
        var bitmap = try roaring.RoaringBitmap.fromBytes(self.allocator, self.entries.items[i].value);
        defer bitmap.deinit();
        return bitmap.contains(@truncate(version));
    }

    fn loadTipAlloc(ptr: *anyopaque, allocator: Allocator, scope: []const u8) anyerror![]native_catalog_backend.Entry {
        _ = scope;
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var out = std.ArrayListUnmanaged(native_catalog_backend.Entry).empty;
        errdefer out.deinit(allocator);
        for (self.entries.items) |e| {
            const ns = e.namespace orelse continue;
            if (!std.mem.eql(u8, ns, native_catalog_backend.tip_namespace)) continue;
            try out.append(allocator, .{ .namespace = try allocator.dupe(u8, ns), .key = try allocator.dupe(u8, e.key), .value = try allocator.dupe(u8, e.value) });
        }
        return try out.toOwnedSlice(allocator);
    }

    pub fn deinit(self: *@This(), allocator: Allocator) void {
        for (self.entries.items) |e| {
            if (e.namespace) |n| allocator.free(n);
            allocator.free(e.key);
            allocator.free(e.value);
        }
        self.entries.deinit(allocator);
        for (self.changes.items) |change| {
            if (change.namespace) |n| allocator.free(n);
            allocator.free(change.key);
        }
        self.changes.deinit(allocator);
    }
};

fn openVersionedTestIndex(alloc: Allocator, test_sink: *InlinePublicationTestSink, path: anytype) !PersistentIndex {
    const pi = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .native_catalog,
        .main_native_catalog_sink = test_sink.resolvingSink(),
    });
    try std.testing.expect(pi.versioned);
    return pi;
}

test "persistent index pins a single inline payload across merge and reopen" {
    const a = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = a };
    defer sink.deinit(a);
    var buf: [256]u8 = undefined;
    const path = persistTmpPath(&buf);
    defer cleanupPersistDir(path);
    var names: [512][8]u8 = undefined;
    var docs: [names.len]TestDoc = undefined;
    for (&docs, &names, 0..) |*doc, *name, i| {
        std.mem.writeInt(u64, name, @intCast(i), .big);
        doc.* = .{ .doc_id = name, .term = "alpha", .version = try DocVersion.of(nextTestWriteSequence(), 0) };
    }
    const bytes = try buildVersionedSegment(a, &docs);
    defer a.free(bytes);
    try std.testing.expect(bytes.len >= 4096);
    const Check = struct {
        fn shared(pi: *PersistentIndex) !void {
            const snap = pi.writer.acquireSnapshot();
            defer snap.release();
            try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
            const seg = snap.segments[0];
            try std.testing.expect(seg.data == .owned_view);
            try std.testing.expect(!seg.data.isFileBacked());
            var one = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
            const column = (try seg.reader.docVersionsAlloc(one.allocator())) orelse return error.MissingDocVersion;
            defer one.allocator().free(column);
            try std.testing.expectEqual(@as(usize, 512), column.len);
            try std.testing.expectEqual(try seg.reader.encoded().docVersion(0), @as(?u64, column[0]));
            const key = std.mem.toBytes(std.mem.nativeToBig(u64, seg.id));
            var read = try pi.beginReadMainTxn();
            defer read.abort();
            const record = try read.get(.segments, &key);
            try std.testing.expect(record.ptr == seg.data.bytes().ptr);
        }
    };
    {
        var pi = try openVersionedTestIndex(a, &sink, path);
        defer pi.close();
        try pi.indexSegment(bytes);
        try Check.shared(&pi);
        const before = pi.writer.acquireSnapshot();
        defer before.release();
        sink.require_merge_resolution_first = true;
        try pi.replaceSegments(&.{before.segments[0].id}, bytes);
        try Check.shared(&pi);
        const replacement_id = pi.writer.snapshot().segments[0].id;
        {
            var pause = PersistentIndex.TestMergeCommit{ .fail = true };
            PersistentIndex.test_merge_commit = &pause;
            defer PersistentIndex.test_merge_commit = null;
            const abandoned = try a.alloc([]u8, 1);
            abandoned[0] = try a.dupe(u8, bytes);
            try std.testing.expectError(error.PersistentDescriptorAdmissionExhausted, pi.replaceSegmentsIfActiveManyOwned(&.{replacement_id}, abandoned));
            try std.testing.expectEqual(replacement_id, pi.writer.snapshot().segments[0].id);
            try Check.shared(&pi);
        }
        const merged = try a.alloc([]u8, 1);
        merged[0] = try a.dupe(u8, bytes);
        sink.merge_inputs = merged;
        defer sink.merge_inputs = null;
        try std.testing.expect(try pi.replaceSegmentsIfActiveManyOwned(&.{replacement_id}, merged));
        try Check.shared(&pi);
        try std.testing.expectEqualSlices(u8, bytes, before.segments[0].data.bytes());
    }
    sink.require_merge_resolution_first = false;
    var reopened = try openVersionedTestIndex(a, &sink, path);
    defer reopened.close();
    try Check.shared(&reopened);
}

// The doc map follows each key's current version through publication,
// overwrite and delete; merges move no version, so they leave it alone.
test "persistent index doc map names each key's current version" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try pi.indexSegment(first);
    const v1 = (try test_sink.docVersion("doc:a")).?;

    // An overwrite: the new copy is current, the old one dead.
    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try pi.indexSegment(second);
    const v2 = (try test_sink.docVersion("doc:a")).?;
    try std.testing.expect(v2 > v1);
    try std.testing.expect(try test_sink.isDead(v1));
    try std.testing.expect(!try test_sink.isDead(v2));

    const other = try buildSimpleSegment(alloc, "doc:b", "gamma");
    defer alloc.free(other);
    try pi.indexSegment(other);
    const vb = (try test_sink.docVersion("doc:b")).?;

    // A late copy older than the current version is born dead.
    const late = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:b", .term = "stale", .version = vb - 1 }});
    defer alloc.free(late);
    try pi.indexSegment(late);
    try std.testing.expectEqual(vb, (try test_sink.docVersion("doc:b")).?);
    try std.testing.expect(try test_sink.isDead(vb - 1));

    // A delete leaves a marker at its version and kills the current copy.
    const delete_version = try DocVersion.of(nextTestWriteSequence(), 0);
    try pi.deleteVersioned(&.{"doc:b"}, &.{delete_version});
    try std.testing.expectEqual(DocVersion.deletion(delete_version), (try test_sink.docVersion("doc:b")).?);
    try std.testing.expect(try test_sink.isDead(vb));

    // Queries see exactly the current copies.
    const snap = pi.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());

    // The doc map stays out of the in-memory mirror.
    var txn = try pi.beginReadMainTxn();
    defer txn.abort();
    var cursor = try txn.openCursor(.docmap);
    defer cursor.close();
    try std.testing.expect((try cursor.first()) == null);
}

test "persistent index field withdrawals survive retries and do not erase newer copies" {
    const t = std.testing;
    const alloc = t.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const first = try buildSimpleSegment(alloc, "a", "original");
    defer alloc.free(first);
    try pi.indexSegment(first);
    const old = (try test_sink.docVersion("a")).?;
    const second = try buildSimpleSegment(alloc, "b", "other");
    defer alloc.free(second);
    try pi.indexSegment(second);
    const sibling = (try test_sink.docVersion("b")).?;
    const record = nextTestWriteSequence();
    const withdrawal = VersionedChange{ .key = "a", .version = DocVersion.deletion(try DocVersion.of(record, 3)) };
    const deleted = try DocVersion.of(record, 0);
    try pi.deleteVersionedWithWithdrawals(&.{"b"}, &.{deleted}, &.{withdrawal});
    try t.expectEqual(withdrawal.version, (try test_sink.docVersion("a")).?);
    try t.expectEqual(DocVersion.deletion(deleted), (try test_sink.docVersion("b")).?);
    try t.expect(try test_sink.isDead(old));
    try t.expect(try test_sink.isDead(sibling));
    try t.expect(DocVersion.coversReplayCopy(withdrawal.version, try DocVersion.of(record, 3)));

    const newest = try buildSimpleSegment(alloc, "a", "restored");
    defer alloc.free(newest);
    try pi.indexSegment(newest);
    const live = (try test_sink.docVersion("a")).?;
    try t.expect(live > DocVersion.order(withdrawal.version));
    try pi.deleteVersionedWithWithdrawals(&.{}, &.{}, &.{withdrawal});
    try t.expectEqual(live, (try test_sink.docVersion("a")).?);
    try t.expect(!try test_sink.isDead(live));
    const snap = pi.writer.acquireSnapshot();
    defer snap.release();
    try t.expectEqual(@as(u32, 1), snap.liveDocCount());
}

// A replay of a record some process already applied must not publish a
// second copy of a published version: a merge that drops one copy prunes the
// version from the dead set, and the other copy is live again. The replay
// path skips every copy whose version the tip already covers.
test "persistent index reports versions the tip already covers" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try pi.indexSegment(first);
    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try pi.indexSegment(second);
    const v2 = (try test_sink.docVersion("doc:a")).?;

    var versions: [2]?u64 = undefined;
    try pi.loadVersionsAtTip(alloc, &.{ "doc:a", "doc:never" }, &versions);
    try std.testing.expectEqual(@as(?u64, v2), versions[0]);
    try std.testing.expectEqual(@as(?u64, null), versions[1]);

    const delete_version = try DocVersion.of(nextTestWriteSequence(), 0);
    try pi.deleteVersioned(&.{"doc:a"}, &.{delete_version});
    try pi.loadVersionsAtTip(alloc, &.{ "doc:a", "doc:never" }, &versions);
    try std.testing.expectEqual(DocVersion.order(delete_version), DocVersion.order(versions[0].?));
    try std.testing.expectEqual(@as(?u64, null), versions[1]);
}

// A merge decides nothing per document: a write another process commits
// after the merge read its inputs is kept (its old copy dead in the output,
// through the dead set) instead of the merge being refused or resurrecting
// the old version. The other process's counter is never lowered, and the
// versions the merge dropped leave the dead set.
test "persistent index merge keeps another process's rewrite and prunes what it dropped" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();
    try std.testing.expect(pi.resolvesAtTip());

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try pi.indexSegment(first);
    const second = try buildSimpleSegment(alloc, "doc:b", "beta");
    defer alloc.free(second);
    try pi.indexSegment(second);
    const third = try buildSimpleSegment(alloc, "doc:c", "gamma");
    defer alloc.free(third);
    try pi.indexSegment(third);
    const va = (try test_sink.docVersion("doc:a")).?;
    const vb = (try test_sink.docVersion("doc:b")).?;
    const vc = (try test_sink.docVersion("doc:c")).?;
    // doc:c is deleted before the merge reads its inputs: the merge drops it.
    try pi.deleteVersioned(&.{"doc:c"}, &.{try DocVersion.of(nextTestWriteSequence(), 0)});
    try std.testing.expect(try test_sink.isDead(vc));

    var ids = std.ArrayListUnmanaged(u64).empty;
    defer ids.deinit(alloc);
    {
        const snap = pi.writer.acquireSnapshot();
        defer snap.release();
        for (snap.segments) |segment| try ids.append(alloc, segment.id);
    }

    // Another process rewrites doc:a (killing its version) and advances the
    // counter; this process's memory knows neither.
    const foreign = try DocVersion.of(nextTestWriteSequence(), 0);
    try test_sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(foreign));
    {
        var key = deadKey(@intCast(va >> 32));
        var bitmap = if (test_sink.findIndex(dead_namespace, &key)) |i| try roaring.RoaringBitmap.fromBytes(alloc, test_sink.entries.items[i].value) else roaring.RoaringBitmap.init(alloc);
        defer bitmap.deinit();
        try bitmap.add(@truncate(va));
        const bytes = try bitmap.toBytes(alloc);
        defer alloc.free(bytes);
        try test_sink.foreignPut(dead_namespace, &key, bytes);
    }
    try test_sink.foreignPut("meta", meta_next_seg_id, &PersistentIndex.nextSegmentIdValue(901, 0));

    const merged = try alloc.alloc([]u8, 1);
    merged[0] = try buildVersionedSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha", .version = va },
        .{ .doc_id = "doc:b", .term = "beta", .version = vb },
    });
    try std.testing.expect(try pi.replaceSegmentsIfActiveManyOwnedWithDeletes(ids.items, merged, null));

    // The doc map is untouched; the counter is not lowered.
    try std.testing.expectEqual(foreign, (try test_sink.docVersion("doc:a")).?);
    try std.testing.expectEqual(vb, (try test_sink.docVersion("doc:b")).?);
    try std.testing.expect(try test_sink.segmentCounter() >= 901);
    // doc:c's version left the dead set with the input that held it.
    try std.testing.expect(!try test_sink.isDead(vc));
    try std.testing.expect(try test_sink.isDead(va));

    // The merged copy of doc:a is dead in memory too.
    const snap = pi.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
    // A new id: from the block this process reserved at the tip, or above.
    try std.testing.expect(std.mem.indexOfScalar(u64, ids.items, snap.segments[0].id) == null);
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
}

// An input another process already merged away refuses the merge at the tip.
test "persistent index merge is refused when an input is no longer active at the tip" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try pi.indexSegment(first);
    const second = try buildSimpleSegment(alloc, "doc:b", "beta");
    defer alloc.free(second);
    try pi.indexSegment(second);
    const va = (try test_sink.docVersion("doc:a")).?;
    const vb = (try test_sink.docVersion("doc:b")).?;
    var ids: [2]u64 = undefined;
    {
        const snap = pi.writer.acquireSnapshot();
        defer snap.release();
        for (snap.segments, 0..) |segment, i| ids[i] = segment.id;
    }
    const marker = activeSegmentMetaKey(ids[0]);
    try test_sink.foreignDelete("meta", &marker);

    const merged = try alloc.alloc([]u8, 1);
    merged[0] = try buildVersionedSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha", .version = va },
        .{ .doc_id = "doc:b", .term = "beta", .version = vb },
    });
    try std.testing.expectError(error.IndexScopeChanged, pi.replaceSegmentsIfActiveManyOwnedWithDeletes(&ids, merged, null));
    try std.testing.expectEqual(va, (try test_sink.docVersion("doc:a")).?);
    try std.testing.expectEqual(vb, (try test_sink.docVersion("doc:b")).?);
}

// Background counter writes raise the counter at the tip, never lower it.
test "persistent index never lowers a segment counter another process advanced" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try pi.indexSegment(first);
    var seg_id: u64 = 0;
    {
        const snap = pi.writer.acquireSnapshot();
        defer snap.release();
        seg_id = snap.segments[0].id;
    }
    try test_sink.foreignPut("meta", meta_next_seg_id, &PersistentIndex.nextSegmentIdValue(5000, 0));
    try pi.removeSegments(&.{seg_id});
    try std.testing.expectEqual(@as(u64, 5000), try test_sink.segmentCounter());
}

// An index from before versions is flagged for its owner to rebuild; once
// reset, it is versioned and holds no version history.
test "persistent index from an older format is rebuilt into the versioned format" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    {
        var pi = try openVersionedTestIndex(alloc, &test_sink, path);
        defer pi.close();
        const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
        defer alloc.free(seg);
        try pi.indexSegment(seg);
    }
    // Rewind the format marker, as an index written before versions has.
    try test_sink.foreignDelete("meta", meta_text_storage_format);
    var pi = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .native_catalog,
        .main_native_catalog_sink = test_sink.resolvingSink(),
    });
    defer pi.close();
    try std.testing.expect(!pi.versioned and pi.needs_version_rebuild);
    try pi.resetAllForRebuild();
    try std.testing.expect(pi.versioned and !pi.needs_version_rebuild);
    try std.testing.expect((try test_sink.docVersion("doc:a")) == null);
    const snap = pi.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 0), snap.segments.len);
}

// A merge folds level-0 records like segments: it checks each at the tip,
// deletes it, and publishes a real segment carrying the same versions.
test "persistent index merge folds level-0 records into a segment" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &test_sink, path);
    defer pi.close();

    const level0 = try buildSimpleSegment(alloc, "doc:a", "alpha");
    var publication = try pi.prepareInlineSegmentPublication(level0);
    const l0_id = publication.seg_id;
    const va = publication.copies[0].version;
    try test_sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(va));
    const mutations = publication.mutations();
    try InlinePublicationTestSink.submit(&test_sink, "", &mutations, true);
    try pi.installInlineSegmentPublication(&publication, null);
    const other = try buildSimpleSegment(alloc, "doc:b", "beta");
    defer alloc.free(other);
    try pi.indexSegment(other);
    const vb = (try test_sink.docVersion("doc:b")).?;
    var ids = std.ArrayListUnmanaged(u64).empty;
    defer ids.deinit(alloc);
    {
        const snap = pi.writer.acquireSnapshot();
        defer snap.release();
        for (snap.segments) |segment| try ids.append(alloc, segment.id);
    }
    try std.testing.expect(std.mem.indexOfScalar(u64, ids.items, l0_id) != null);

    const merged = try alloc.alloc([]u8, 1);
    merged[0] = try buildVersionedSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha", .version = va },
        .{ .doc_id = "doc:b", .term = "beta", .version = vb },
    });
    try std.testing.expect(try pi.replaceSegmentsIfActiveManyOwnedWithDeletes(ids.items, merged, null));
    const key = l0Key(l0_id);
    try std.testing.expect(test_sink.findIndex(l0_namespace, &key) == null);
    const snap = pi.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
    try std.testing.expect(!isL0SegmentId(snap.segments[0].id));
    try std.testing.expectEqual(@as(u32, 2), snap.liveDocCount());
}

test "persistent index publishes an inline write as a level-0 record and reloads it" {
    // An inline write's segment is one level-0 record keyed by its first
    // version: no segment id, range or active marker. Install adds it to the
    // writer snapshot; a reopen loads it from the file.
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
    var seg_id: u64 = 0;
    {
        var pi = try openVersionedTestIndex(alloc, &test_sink, path);
        defer pi.close();
        var publication = try pi.prepareInlineSegmentPublication(seg);
        seg_id = publication.seg_id;
        try std.testing.expect(isL0SegmentId(seg_id));
        {
            const snap = pi.writer.acquireSnapshot();
            defer snap.release();
            try std.testing.expectEqual(@as(usize, 0), snap.segments.len);
        }
        try test_sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(publication.copies[0].version));
        // Stands in for the write's own native transaction committing it.
        const mutations = publication.mutations();
        try InlinePublicationTestSink.submit(&test_sink, "", &mutations, true);
        switch (pi.main_store_owner) {
            .native_catalog => |backend| try backend.applyExternallyCommittedMutations(&mutations),
            else => return error.TestUnexpectedResult,
        }
        try pi.installInlineSegmentPublication(&publication, null);
        const snap = pi.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
        try std.testing.expectEqual(seg_id, snap.segments[0].id);
        var txn = try pi.beginReadMainTxn();
        defer txn.abort();
        const active_ids = try pi.loadActiveSegmentIds(&txn, alloc);
        defer alloc.free(active_ids);
        try std.testing.expectEqual(@as(usize, 0), active_ids.len);
    }
    var reopened = try openVersionedTestIndex(alloc, &test_sink, path);
    defer reopened.close();
    const snap = reopened.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
    try std.testing.expectEqual(seg_id, snap.segments[0].id);
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
    // A level-0 id never advances the segment counter.
    try std.testing.expect(!isL0SegmentId(reopened.writer.next_segment_id));
    // Reopening leaves version routing cold. Prepare the first overwrite
    // outside publication, then install its death using the prepared route.
    var death = PersistentIndex.VersionResolution.init(&reopened);
    defer death.deinit();
    try death.newly_dead.append(death.result_arena.allocator(), (try test_sink.docVersion("doc:a")).?);
    try std.testing.expect(try death.needsVersionColumns());
    try death.prepareVersionColumns();
    try std.testing.expect(!try death.needsVersionColumns());
    try death.installChecked();
    try std.testing.expect(!death.routing_queued);
    try std.testing.expectEqual(@as(u32, 0), snap.liveDocCount());
}

test "persistent index masks a late level-0 install and clears it on rebuild" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try openVersionedTestIndex(alloc, &sink, path);
        defer pi.close();
        const bytes = try buildSimpleSegment(alloc, "doc:a", "old");
        var publication = pi.prepareInlineSegmentPublication(bytes) catch |err| {
            alloc.free(bytes);
            return err;
        };
        const version = publication.copies[0].version;
        const mutations = publication.mutations();
        try InlinePublicationTestSink.submit(&sink, "", &mutations, true);
        try pi.applyExternallyCommittedMutationsIfNativeCatalog(&mutations);
        try sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(DocVersion.deletion(version)));

        pi.installDeadVersions(&.{version});
        try pi.installInlineSegmentPublication(&publication, null);
        {
            const snapshot = pi.writer.acquireSnapshot();
            defer snapshot.release();
            try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
            try std.testing.expectEqual(@as(u32, 0), snapshot.liveDocCount());
        }
        try pi.resetAllForRebuild();
    }
    var reopened = try openVersionedTestIndex(alloc, &sink, path);
    defer reopened.close();
    const snapshot = reopened.writer.acquireSnapshot();
    defer snapshot.release();
    try std.testing.expectEqual(@as(usize, 0), snapshot.segments.len);
}

// A bulk install's deletion bitmap: a copy is masked when it died at its own
// commit (born behind a newer copy) or a later install parked its death, and
// a parked death is consumed. One death set per install (not a scan of the
// commit's deaths per copy) keeps a batch of overwrites linear.
test "persistent index inline deletion bitmap masks commit-time and parked deaths in a bulk install" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &sink, path);
    defer pi.close();

    const count = 512;
    var copies: [count]VersionedChange = undefined;
    for (&copies, 0..) |*copy, i| copy.* = .{ .key = "doc", .version = try DocVersion.of(@intCast(i + 1), 0) };
    var resolution = PersistentIndex.VersionResolution.init(&pi);
    defer resolution.deinit();
    const ra = resolution.result_arena.allocator();
    // Every third copy died at its commit (resolver deaths and supplied
    // ones), every fifth was killed first by a later install.
    for (copies, 0..) |copy, i| {
        if (i % 3 == 0) try (if (i % 2 == 0) &resolution.newly_dead else &resolution.extra_dead).append(ra, copy.version);
    }
    // A death of a version outside this install stays parked.
    const foreign = try DocVersion.of(count + 10, 0);
    {
        const locations = &pi.version_locations;
        @import("antfly_platform").sync.lockYielding(&locations.mutex);
        defer locations.mutex.unlock();
        for (copies, 0..) |copy, i| if (i % 5 == 0) try locations.parked.put(alloc, copy.version, {});
        try locations.parked.put(alloc, foreign, {});
    }
    var bitmap = (try pi.inlineDeletionBitmap(&copies, &resolution)).?;
    defer bitmap.deinit();
    for (0..count) |i| try std.testing.expectEqual(i % 3 == 0 or i % 5 == 0, bitmap.contains(@intCast(i)));
    const locations = &pi.version_locations;
    try std.testing.expectEqual(@as(u32, 1), locations.parked.count());
    try std.testing.expect(locations.parked.contains(foreign));

    // Nothing dead and nothing parked for this install: no bitmap.
    var clean = PersistentIndex.VersionResolution.init(&pi);
    defer clean.deinit();
    try std.testing.expect((try pi.inlineDeletionBitmap(copies[1..2], &clean)) == null);
}

// Installs can complete out of commit order. The mirror keeps each key's
// latest committed decision, and decisions that never commit leave no trace.
test "persistent index mirror keeps committed decisions in commit order" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &sink, path);
    defer pi.close();

    const first = try DocVersion.of(1, 0);
    const second = try DocVersion.of(2, 0);
    const key = deadKey(@intCast(first >> 32));
    var bitmap = roaring.RoaringBitmap.init(alloc);
    defer bitmap.deinit();
    try bitmap.add(@truncate(first));
    const older_value = try bitmap.toBytes(alloc);
    defer alloc.free(older_value);
    try bitmap.add(@truncate(second));
    const newer_value = try bitmap.toBytes(alloc);
    defer alloc.free(newer_value);
    var empty = roaring.RoaringBitmap.init(alloc);
    defer empty.deinit();
    const empty_value = try empty.toBytes(alloc);
    defer alloc.free(empty_value);

    const Decision = struct {
        key: []const u8,
        value: []const u8,
        fn resolve(ptr: *anyopaque, _: native_catalog_backend.TipReader, resolver: *native_catalog_backend.Resolver) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try resolver.put(dead_namespace, self.key, self.value);
        }
        fn noTip(_: *anyopaque, _: Allocator, _: ?[]const u8, _: []const u8) anyerror!?[]u8 {
            return null;
        }
    };
    const backend = pi.nativeCatalogBackend().?;
    const tip: native_catalog_backend.TipReader = .{ .ptr = undefined, .getFn = Decision.noTip };
    const Check = struct {
        fn deadSet(index: *PersistentIndex, a: Allocator) !DeadVersions {
            var read = try index.beginReadMainTxn();
            defer read.abort();
            return try DeadVersions.load(a, &read);
        }
    };

    // Two installs pending, as two inline writes' level-0 publications.
    backend.beginPendingDecision();
    backend.beginPendingDecision();
    var older: Decision = .{ .key = &key, .value = older_value };
    var newer: Decision = .{ .key = &key, .value = newer_value };
    var wrong: Decision = .{ .key = &key, .value = empty_value };
    var first_resolver = native_catalog_backend.Resolver.init(alloc, &older, Decision.resolve);
    defer first_resolver.deinit();
    first_resolver.stamp_backend = backend;
    try first_resolver.run(tip);

    // Newer decisions on the same key that are still tentative, or that
    // fail, never stop an older committed install.
    var tentative = native_catalog_backend.Resolver.init(alloc, &wrong, Decision.resolve);
    defer tentative.deinit();
    tentative.stamp_backend = backend;
    try tentative.run(tip);
    var failed = native_catalog_backend.Resolver.init(alloc, &wrong, Decision.resolve);
    defer failed.deinit();
    failed.stamp_backend = backend;
    try failed.run(tip);
    try failed.run(tip);

    var second_resolver = native_catalog_backend.Resolver.init(alloc, &newer, Decision.resolve);
    defer second_resolver.deinit();
    second_resolver.stamp_backend = backend;
    try second_resolver.run(tip);

    // The newer committed decision installs first; the older one is kept out.
    try backend.applyDecided(second_resolver.outputs.items, second_resolver.stamp);
    backend.finishPendingDecision();
    try backend.applyDecided(first_resolver.outputs.items, first_resolver.stamp);
    backend.finishPendingDecision();
    {
        var dead = try Check.deadSet(&pi, alloc);
        defer dead.deinit();
        try std.testing.expect(dead.contains(first) and dead.contains(second));
    }

    // In commit order, with no install pending, each applies and nothing
    // stays recorded.
    var again = native_catalog_backend.Resolver.init(alloc, &older, Decision.resolve);
    defer again.deinit();
    again.stamp_backend = backend;
    try again.run(tip);
    try backend.applyDecided(again.outputs.items, again.stamp);
    {
        var dead = try Check.deadSet(&pi, alloc);
        defer dead.deinit();
        try std.testing.expect(dead.contains(first) and !dead.contains(second));
    }
    try std.testing.expectEqual(@as(u32, 0), backend.applied_stamps.count());
}

// A peer can retire or merge what a pending local publication will add:
// the index refuses a peer delta until its own installs land.
test "persistent index refuses a peer delta while a level-0 install is pending" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var pi = try openVersionedTestIndex(alloc, &sink, path);
    defer pi.close();
    const bytes = try buildSimpleSegment(alloc, "doc:a", "alpha");
    var publication = pi.prepareInlineSegmentPublication(bytes) catch |err| {
        alloc.free(bytes);
        return err;
    };
    const key = publication.l0_key;
    try std.testing.expectError(error.UnsupportedRefresh, pi.refreshPeerDelta(&.{.{ .namespace = l0_namespace, .key = &key, .is_delete = true }}));
    publication.abort(alloc);
    try std.testing.expectEqual(@as(u32, 0), pi.inline_segments_pending.load(.acquire));
}

test "persistent index prepares a merged seal mutation without committing, and returns null once already covered" {
    const alloc = std.testing.allocator;

    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);

    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .native_catalog,
        .main_native_catalog_sink = test_sink.sink(),
    });
    defer pi.close();

    const first: projection_seal.Seal = .{ .root = 1, .namespace = @splat(1), .generation = 1, .config_hash = 1, .applied_sequence = 5 };
    var publication = (try pi.prepareInlineProjectionSealMutation(first)) orelse return error.TestUnexpectedResult;
    const mutation = publication.mutation();
    try std.testing.expectEqualStrings(projection_seal.metadata_key, mutation.key);
    try std.testing.expect((try projection_seal.Seal.decode(mutation.value)).applied_sequence == 5);
    // Not committed yet: this index's own read must not see it.
    try std.testing.expect((try pi.loadProjectionSeal(alloc)) == null);

    switch (pi.main_store_owner) {
        .native_catalog => |backend| try backend.applyExternallyCommittedMutations(&.{mutation}),
        else => return error.TestUnexpectedResult,
    }

    const loaded = (try pi.loadProjectionSeal(alloc)) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 5), loaded.applied_sequence);

    // A second publication with an older applied_sequence merges forward
    // (never backward) and is reported as already covered.
    const second: projection_seal.Seal = .{ .root = 1, .namespace = @splat(1), .generation = 1, .config_hash = 1, .applied_sequence = 3 };
    try std.testing.expect((try pi.prepareInlineProjectionSealMutation(second)) == null);

    // A different identity is refused.
    const mismatched: projection_seal.Seal = .{ .root = 2, .namespace = @splat(1), .generation = 1, .config_hash = 1, .applied_sequence = 9 };
    try std.testing.expectError(error.ProjectionSealIdentityChanged, pi.prepareInlineProjectionSealMutation(mismatched));
}

test "persistent index open prunes stale active segment references" {
    const alloc = std.testing.allocator;
    for ([_]enum { missing, empty_owned, empty_supplied }{ .missing, .empty_owned, .empty_supplied }) |fixture| {
        var path_buf: [256]u8 = undefined;
        const path = persistTmpPath(&path_buf);
        defer cleanupPersistDir(path);

        {
            var pi = try PersistentIndex.open(alloc, .{ .path = path });
            defer pi.close();

            const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
            defer alloc.free(seg);
            try pi.indexSegment(seg);

            var txn = try pi.beginWriteMainTxn();
            errdefer txn.abort();

            const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, @as(u64, 1)));
            txn.delete(.segments, &seg_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            try pi.deleteSegmentRange(&txn, 1);
            try txn.commit();
            if (fixture == .missing) {
                pi.deleteSegmentFile(1);
            } else {
                const files = &pi.segment_files.?;
                const segment_path = try files.pathAlloc(1);
                defer alloc.free(segment_path);
                try files.storage.writeFileAbsolute(segment_path, "");
            }
        }

        {
            var native = if (fixture == .empty_supplied) try storage_io.NativeStorage.init(alloc, .threaded) else null;
            defer if (native) |*storage| storage.deinit();
            var pi = try PersistentIndex.open(alloc, .{
                .path = path,
                .main_lsm_storage = if (native) |*storage| storage.storage() else null,
            });
            defer pi.close();
            try std.testing.expectEqual(@as(usize, 0), pi.snapshot().segments.len);

            const ranges = try pi.activeSegmentRanges(alloc);
            defer {
                for (ranges) |*range| range.deinit(alloc);
                alloc.free(ranges);
            }
            try std.testing.expectEqual(@as(usize, 0), ranges.len);

            var txn = try pi.beginReadMainTxn();
            defer txn.abort();
            const active_ids = try pi.loadActiveSegmentIds(&txn, alloc);
            defer alloc.free(active_ids);
            try std.testing.expectEqual(@as(usize, 0), active_ids.len);
        }
    }
}

test "persistent index writable open maps the current active segment pathname" {
    if (builtin.os.tag != .linux and (builtin.os.tag != .macos or !builtin.link_libc)) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const bytes = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(bytes);
    {
        var index = try PersistentIndex.open(alloc, .{ .path = path });
        defer index.close();
        try index.indexSegment(bytes);
        try index.syncMain(true);
    }

    var reader_storage = try storage_io.NativeStorage.init(alloc, .threaded);
    defer reader_storage.deinit();
    var publisher_storage = try storage_io.NativeStorage.init(alloc, .threaded);
    defer publisher_storage.deinit();
    const segment_path = try std.fmt.allocPrint(alloc, "{s}/segments/1.seg", .{path});
    defer alloc.free(segment_path);
    const replacement_path = try std.fmt.allocPrint(alloc, "{s}.replacement", .{segment_path});
    defer alloc.free(replacement_path);

    const publisher = publisher_storage.storage();
    try publisher.renameAbsolute(segment_path, replacement_path);
    try publisher.writeFileAbsolute(segment_path, "stale");
    const reader = reader_storage.storage();
    _ = try reader.fileSize(segment_path);
    try publisher.renameAbsolute(replacement_path, segment_path);
    {
        var stale = try reader.mapImmutableArtifact(alloc, segment_path);
        defer stale.deinit();
        try std.testing.expectEqualStrings("stale", stale.bytes);
    }

    var index = try PersistentIndex.open(alloc, .{ .path = path, .main_lsm_storage = reader });
    defer index.close();
    try std.testing.expectEqual(@as(usize, 1), index.snapshot().segments.len);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(alloc, index.snapshot(), "alpha"));
    var txn = try index.beginReadMainTxn();
    defer txn.abort();
    const ids = try index.loadActiveSegmentIds(&txn, alloc);
    defer alloc.free(ids);
    try std.testing.expectEqualSlices(u64, &.{1}, ids);
}

test "persistent index open releases a rejected segment mapping exactly once" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const Fault = struct {
        var closes: usize = 0;

        fn map(_: *anyopaque, _: Allocator, path: []const u8, _: storage_io.Storage.FreshMappingCachePolicy) !@import("../segment_source.zig").MappedArtifact {
            return .{ .bytes = try mapSegmentFile(path), .context = &closes, .release = close };
        }

        fn close(raw: *anyopaque) void {
            const count: *usize = @ptrCast(@alignCast(raw));
            count.* += 1;
        }
    };
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    {
        var index = try PersistentIndex.open(alloc, .{ .path = path });
        defer index.close();
        const bytes = try buildSimpleSegment(alloc, "doc:a", "alpha");
        defer alloc.free(bytes);
        try index.indexSegment(bytes);
        try index.syncMain(true);
    }

    var native = try storage_io.NativeStorage.init(alloc, .threaded);
    defer native.deinit();
    var storage = native.storage();
    const segment_path = try std.fmt.allocPrint(alloc, "{s}/segments/1.seg", .{path});
    defer alloc.free(segment_path);
    try storage.writeFileAbsolute(segment_path, "corrupt segment");
    var vtable = storage.vtable.*;
    vtable.map_fresh_immutable_artifact = Fault.map;
    storage.vtable = &vtable;
    Fault.closes = 0;
    var index = try PersistentIndex.open(alloc, .{ .path = path, .main_lsm_storage = storage, .read_only = true });
    defer index.close();
    try std.testing.expectEqual(@as(usize, 0), index.snapshot().segments.len);
    try std.testing.expectEqual(@as(usize, 1), Fault.closes);
}

test "persistent index open keeps recovered segment ownership on later catalog error" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();

        const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
        defer alloc.free(seg);
        try pi.indexSegment(seg);

        var txn = try pi.beginWriteMainTxn();
        errdefer txn.abort();
        const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, @as(u64, 1)));
        try txn.put(.deletions, &seg_key, "\x01");
        try txn.commit();
    }

    try std.testing.expectError(error.InvalidRoaringBitmap, PersistentIndex.open(alloc, .{ .path = path }));
}

test "persistent index reopens legacy low-cardinality dense deletion records" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();
        const segment = try buildMultiDocSegment(alloc, &.{
            .{ .doc_id = "doc:a", .term = "alpha" },
            .{ .doc_id = "doc:b", .term = "beta" },
        });
        defer alloc.free(segment);
        try pi.indexSegment(segment);
        var legacy: [6 + 8192]u8 = @splat(0);
        legacy[0] = 1;
        legacy[6] = 2;

        var txn = try pi.beginWriteMainTxn();
        errdefer txn.abort();
        const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, @as(u64, 1)));
        try txn.put(.deletions, &seg_key, &legacy);
        try txn.commit();
    }

    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();
        const deleted = pi.snapshot().segments[0].shared.deleted.?;
        try std.testing.expectEqual(@as(usize, 1), deleted.cardinality());
        try std.testing.expect(!deleted.contains(0));
        try std.testing.expect(deleted.contains(1));

        // A canonical bitmap is still invalid for a two-document segment
        // if its deletion ordinal points past the last document.
        var txn = try pi.beginWriteMainTxn();
        errdefer txn.abort();
        const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, @as(u64, 1)));
        try txn.put(.deletions, &seg_key, &.{ 1, 0, 0, 0, 0, 0, 2, 0 });
        try txn.commit();
    }
    try std.testing.expectError(error.InvalidRoaringBitmap, PersistentIndex.open(alloc, .{ .path = path }));
}

test "persistent index classifies active segments for split" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var pi = try PersistentIndex.open(alloc, .{ .path = path });
    defer pi.close();

    const left_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha" },
        .{ .doc_id = "doc:c", .term = "charlie" },
    });
    defer alloc.free(left_seg);
    try pi.indexSegment(left_seg);

    const right_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:m", .term = "middle" },
        .{ .doc_id = "doc:z", .term = "omega" },
    });
    defer alloc.free(right_seg);
    try pi.indexSegment(right_seg);

    const mixed_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:f", .term = "foxtrot" },
        .{ .doc_id = "doc:t", .term = "tango" },
    });
    defer alloc.free(mixed_seg);
    try pi.indexSegment(mixed_seg);

    const plan = try pi.classifyActiveSegmentsForSplit(alloc, "doc:m");
    defer {
        for (plan) |*entry| entry.deinit(alloc);
        alloc.free(plan);
    }

    try std.testing.expectEqual(@as(usize, 3), plan.len);
    try std.testing.expectEqual(SegmentSplitClass.left_only, plan[0].class);
    try std.testing.expectEqual(SegmentSplitClass.right_only, plan[1].class);
    try std.testing.expectEqual(SegmentSplitClass.mixed, plan[2].class);
}

test "persistent index preserves deletion of repeated document versions across reopen" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    {
        var index = try PersistentIndex.open(alloc, .{ .path = path });
        defer index.close();

        const first = try buildSimpleSegment(alloc, "doc:a", "gamma");
        defer alloc.free(first);
        try index.indexSegment(first);
        try std.testing.expect(try index.deleteById("doc:a"));

        const second = try buildSimpleSegment(alloc, "doc:a", "delta");
        defer alloc.free(second);
        try index.indexSegment(second);
        try std.testing.expect(try index.deleteById("doc:a"));

        const final = try buildSimpleSegment(alloc, "doc:a", "epsilon");
        defer alloc.free(final);
        try index.indexSegment(final);
    }

    var reopened = try PersistentIndex.open(alloc, .{ .path = path });
    defer reopened.close();
    const stale = try reopened.snapshot().search(alloc, "body", &.{"gamma"}, 10);
    defer alloc.free(stale.hits);
    try std.testing.expectEqual(@as(u32, 0), stale.total_count);
    const superseded = try reopened.snapshot().search(alloc, "body", &.{"delta"}, 10);
    defer alloc.free(superseded.hits);
    try std.testing.expectEqual(@as(u32, 0), superseded.total_count);
    const current = try reopened.snapshot().search(alloc, "body", &.{"epsilon"}, 10);
    defer alloc.free(current.hits);
    try std.testing.expectEqual(@as(u32, 1), current.total_count);
}

test "persistent index hands off right-only segments to child index" {
    const alloc = std.testing.allocator;
    var src_path_buf: [256]u8 = undefined;
    const src_path = persistTmpPath(&src_path_buf);
    defer cleanupPersistDir(src_path);

    var dest_path_buf: [256]u8 = undefined;
    const dest_path = persistTmpPath(&dest_path_buf);
    defer cleanupPersistDir(dest_path);

    var src = try PersistentIndex.open(alloc, .{ .path = src_path });
    defer src.close();

    const left_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha" },
        .{ .doc_id = "doc:c", .term = "charlie" },
    });
    defer alloc.free(left_seg);
    try src.indexSegment(left_seg);

    const right_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:m", .term = "middle" },
        .{ .doc_id = "doc:z", .term = "omega" },
    });
    defer alloc.free(right_seg);
    try src.indexSegment(right_seg);
    try std.testing.expect(try src.deleteById("doc:z"));

    const right_key = std.mem.toBytes(std.mem.nativeToBig(u64, @as(u64, 2)));
    {
        // Simulate a deletion mask written before canonical serialization.
        var legacy: [6 + 8192]u8 = @splat(0);
        legacy[0] = 1;
        legacy[6] = 2;
        var txn = try src.beginWriteMainTxn();
        errdefer txn.abort();
        try txn.put(.deletions, &right_key, &legacy);
        try txn.commit();
    }

    const mixed_seg = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:f", .term = "foxtrot" },
        .{ .doc_id = "doc:t", .term = "tango" },
    });
    defer alloc.free(mixed_seg);
    try src.indexSegment(mixed_seg);

    var dest = try PersistentIndex.open(alloc, .{ .path = dest_path });
    defer dest.close();

    // The handoff scratch/result allocator is intentionally distinct from the
    // persistent indexes' allocator. Every temporary and returned allocation
    // must be released through the allocator supplied to the API.
    var handoff_arena = std.heap.ArenaAllocator.init(alloc);
    defer handoff_arena.deinit();
    const handoff_alloc = handoff_arena.allocator();
    var handoff = try src.handoffRightOnlySegmentsToChildDetailed(&dest, "doc:m", handoff_alloc, true);
    defer handoff.deinit(handoff_alloc);
    try std.testing.expectEqual(@as(usize, 1), handoff.transferred_segments);

    const ranges = try dest.activeSegmentRanges(alloc);
    defer {
        for (ranges) |*range| range.deinit(alloc);
        alloc.free(ranges);
    }
    try std.testing.expectEqual(@as(usize, 1), ranges.len);
    try std.testing.expectEqualStrings("doc:m", ranges[0].min_doc_key);
    try std.testing.expectEqualStrings("doc:z", ranges[0].max_doc_key);

    {
        var txn = try dest.beginReadMainTxn();
        defer txn.abort();
        const mask = try txn.get(.deletions, &right_key);
        try std.testing.expectEqualSlices(u8, &.{ 1, 0, 0, 0, 0, 0, 1, 0 }, mask);
        var bitmap = try roaring.RoaringBitmap.fromBytes(alloc, mask);
        defer bitmap.deinit();
        try std.testing.expect(bitmap.contains(1));
    }

    const snap = dest.snapshot();
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());

    const middle_results = try snap.search(alloc, "body", &.{"middle"}, 10);
    defer alloc.free(middle_results.hits);
    try std.testing.expectEqual(@as(u32, 1), middle_results.total_count);

    const omega_results = try snap.search(alloc, "body", &.{"omega"}, 10);
    defer alloc.free(omega_results.hits);
    try std.testing.expectEqual(@as(u32, 0), omega_results.total_count);

    const alpha_results = try snap.search(alloc, "body", &.{"alpha"}, 10);
    defer alloc.free(alpha_results.hits);
    try std.testing.expectEqual(@as(u32, 0), alpha_results.total_count);
}

test "persistent namespace adapters expose multi-partition txn operations" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    defer idx.close();

    const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, 7));

    {
        var txn = try idx.beginWriteMainTxn();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put(.meta, meta_committed_lsn, &std.mem.toBytes(@as(u64, 11)));
        try write.put(.segments, &seg_key, "seg7");
        try write.put(.deletions, &seg_key, "del7");
        try write.commit();
    }

    {
        var txn = try idx.beginReadMainTxn();
        defer txn.abort();
        var read = txn.readAdapter();
        const lsn_bytes = try read.get(.meta, meta_committed_lsn);
        try std.testing.expectEqual(@as(u64, 11), std.mem.readInt(u64, lsn_bytes[0..8], .little));
        try std.testing.expectEqualStrings("seg7", try read.get(.segments, &seg_key));
        try std.testing.expectEqualStrings("del7", try read.get(.deletions, &seg_key));
    }
}

test "persistent backend store opens concrete txn handles" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    defer idx.close();

    const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, 8));
    var backend = idx.backendStore();
    try std.testing.expect(backend.capabilities().native_namespaces);

    {
        var txn = try backend.beginWrite();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put(.segments, &seg_key, "seg8");
        try write.commit();
    }

    {
        var txn = try backend.beginRead();
        defer txn.abort();
        var read = txn.readAdapter();
        try std.testing.expectEqualStrings("seg8", try read.get(.segments, &seg_key));
    }

    {
        var batch = try backend.beginBatch();
        errdefer batch.abort();
        var write = batch.writeAdapter();
        try write.put(.meta, meta_committed_lsn, &std.mem.toBytes(@as(u64, 13)));
        try write.commit();
    }
}

test "persistent backend runtime erases namespace store handles" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    defer idx.close();

    var runtime = try backend_erased.namespaceStoreFrom(
        std.testing.allocator,
        idx.backendStore(),
        MainKeyspace,
        mapRuntimeNamespace,
    );
    defer runtime.deinit();
    try std.testing.expect(runtime.capabilities().native_namespaces);

    const seg_key = std.mem.toBytes(std.mem.nativeToBig(u64, 12));

    {
        var txn = try runtime.beginWrite();
        try txn.put(.{ .name = "segments" }, &seg_key, "seg12");
        try txn.put(.{}, meta_committed_lsn, &std.mem.toBytes(@as(u64, 21)));
        try txn.commit();
    }

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("seg12", try txn.get(.{ .name = "segments" }, &seg_key));
        const lsn = try txn.get(.{}, meta_committed_lsn);
        try std.testing.expectEqual(@as(u64, 21), std.mem.readInt(u64, lsn[0..8], .little));
    }
}

test "persistent index reopens with durable lsm main backend" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg);

    {
        var idx = try PersistentIndex.open(alloc, .{
            .path = path,
            .main_backend = .lsm,
        });
        defer idx.close();
        try idx.indexSegment(seg);
        try idx.syncMain(true);
        try std.testing.expect(idx.commitStatsSnapshot() == null);
    }

    {
        var idx = try PersistentIndex.open(alloc, .{
            .path = path,
            .main_backend = .lsm,
        });
        defer idx.close();

        const snap = idx.snapshot();
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
        const results = try snap.search(alloc, "body", &.{"alpha"}, 10);
        defer alloc.free(results.hits);
        try std.testing.expectEqual(@as(u32, 1), results.total_count);
    }
}

test "persistent index lsm maintenance debt hint tracks segment store writes" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg);

    var idx = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .lsm,
        .main_lsm_options = .{ .flush_threshold = 1024 },
    });
    defer idx.close();

    try std.testing.expectEqual(@as(u64, 0), idx.lsmMaintenanceDebtHint());

    try idx.indexSegment(seg);
    try std.testing.expect(idx.lsmMaintenanceDebtHint() > 0);

    while (try idx.runLsmMaintenanceStep()) {}
    try std.testing.expectEqual(@as(u64, 0), idx.lsmMaintenanceDebtHint());
}

test "persistent index snapshots use mapped segment files when native storage is available" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    const seg = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg);

    var idx = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .lsm,
    });
    defer idx.close();

    try idx.indexSegment(seg);

    const snap = idx.snapshot();
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
    try std.testing.expect(snap.segments[0].data.isFileBacked());
    try std.testing.expectEqualStrings("doc:a", (try snap.storedDoc(0)).?.id);
}

test "persistent index deletes replaced segment files only after retained snapshot release" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{
        .path = path,
        .main_backend = .lsm,
    });
    defer idx.close();

    const seg_a = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(seg_a);
    try idx.indexSegment(seg_a);

    const seg_b = try buildSimpleSegment(alloc, "doc:z", "omega");
    defer alloc.free(seg_b);
    try idx.indexSegment(seg_b);

    const retained = idx.acquireSnapshot();
    try std.testing.expectEqual(@as(usize, 2), retained.segments.len);

    const store = &idx.segment_files.?;
    const path_1 = try store.pathAlloc(1);
    defer alloc.free(path_1);
    const path_2 = try store.pathAlloc(2);
    defer alloc.free(path_2);

    _ = try store.storage.fileSize(path_1);
    _ = try store.storage.fileSize(path_2);

    const merged = try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "alpha" },
        .{ .doc_id = "doc:z", .term = "omega" },
    });
    defer alloc.free(merged);
    try idx.replaceSegments(&.{ 1, 2 }, merged);

    _ = try store.storage.fileSize(path_1);
    _ = try store.storage.fileSize(path_2);

    retained.release();
    // The final reader transfers ownership. Only maintenance unlinks.
    _ = try store.storage.fileSize(path_1);
    _ = try store.storage.fileSize(path_2);
    try std.testing.expectEqual(@as(usize, 2), idx.readyRetirements());
    try std.testing.expect(try idx.runLsmMaintenanceStep());
    try std.testing.expectError(error.FileNotFound, store.storage.fileSize(path_1));
    try std.testing.expectError(error.FileNotFound, store.storage.fileSize(path_2));
}

test "retired cleanup cannot reuse segment ids across reset" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    var idx_open = true;
    defer if (idx_open) idx.close();

    const old_segment = try buildSimpleSegment(alloc, "doc:old", "old");
    defer alloc.free(old_segment);
    try idx.indexSegment(old_segment);

    const retained = idx.acquireSnapshot();
    var retained_open = true;
    defer if (retained_open) retained.release();
    try idx.removeSegments(&.{1});
    try idx.resetAllForRebuild();

    const rebuilt_segment = try buildSimpleSegment(alloc, "doc:new", "new");
    defer alloc.free(rebuilt_segment);
    try idx.indexSegment(rebuilt_segment);
    try std.testing.expectEqual(@as(u64, 2), idx.snapshot().segments[0].id);

    retained.release();
    retained_open = false;
    idx.close();
    idx_open = false;

    var reopened = try PersistentIndex.open(alloc, .{ .path = path });
    defer reopened.close();
    try std.testing.expectEqual(@as(u32, 1), reopened.snapshot().liveDocCount());
    try std.testing.expectEqual(@as(u64, 2), reopened.snapshot().segments[0].id);
}

test "removed segment high-water survives close with a retained snapshot" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    const old_segment = try buildSimpleSegment(alloc, "doc:old", "old");
    defer alloc.free(old_segment);
    try idx.indexSegment(old_segment);
    const retained = idx.acquireSnapshot();
    var retained_open = true;
    defer if (retained_open) retained.release();
    try idx.removeSegments(&.{1});
    idx.close();

    var reopened = try PersistentIndex.open(alloc, .{ .path = path });
    var reopened_open = true;
    defer if (reopened_open) reopened.close();
    const replacement = try buildSimpleSegment(alloc, "doc:new", "new");
    defer alloc.free(replacement);
    try reopened.indexSegment(replacement);
    try std.testing.expectEqual(@as(u64, 2), reopened.snapshot().segments[0].id);

    retained.release();
    retained_open = false;
    reopened.close();
    reopened_open = false;

    var verified = try PersistentIndex.open(alloc, .{ .path = path });
    defer verified.close();
    try std.testing.expectEqual(@as(u32, 1), verified.snapshot().liveDocCount());
    try std.testing.expectEqual(@as(u64, 2), verified.snapshot().segments[0].id);
}

test "crash rollback fence disarms retained segment cleanup" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);

    var idx = try PersistentIndex.open(alloc, .{ .path = path });
    const segment = try buildSimpleSegment(alloc, "doc:old", "old");
    defer alloc.free(segment);
    try idx.indexSegment(segment);
    const retained = idx.acquireSnapshot();
    var retained_open = true;
    defer if (retained_open) retained.release();
    try idx.removeSegments(&.{1});

    const retired_path = try idx.segment_files.?.pathAlloc(1);
    defer alloc.free(retired_path);
    idx.prepareForCrashRollback();
    idx.abandonAfterCrash();
    retained.release();
    retained_open = false;

    var verifier = try storage_io.NativeStorage.init(alloc, .threaded);
    defer verifier.deinit();
    _ = try verifier.storage().fileSize(retired_path);
}

const PersistentSimAction = persistent_sim_fixture.Action;
pub const VoprAction = PersistentSimAction;
const PersistentCrashOutcome = persistent_sim_fixture.CrashOutcome;
const PersistentSimSegmentSpec = persistent_sim_fixture.SegmentSpec;

pub const VoprSummary = struct {
    doc_count: u32,
    segment_count: usize,
    alpha_hits: usize,
    beta_hits: usize,
    gamma_hits: usize,
};
const PersistentSimSummary = VoprSummary;

fn persistentSimOptionsToIndexOptions(
    path: [*:0]const u8,
    opts: persistent_sim_fixture.Options,
) PersistentIndexOptions {
    return .{
        .path = path,
        .main_no_sync = opts.main_no_sync,
        .main_no_meta_sync = opts.main_no_meta_sync,
        .wal_no_sync = opts.wal_no_sync,
        .main_commit_backend = switch (opts.main_commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
        .wal_commit_backend = switch (opts.wal_commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
    };
}

fn persistentModeledOptionsToIndexOptions(
    path: [*:0]const u8,
    opts: persistent_sim_fixture.Options,
    device_model: *storage_sim.ModeledDevice,
    runtime: *storage_sim.Runtime,
) PersistentIndexOptions {
    var index_opts = persistentSimOptionsToIndexOptions(path, opts);
    index_opts.main_backend = .lsm;
    index_opts.wal_backend = .lsm;
    index_opts.main_lsm_storage = device_model.storage();
    index_opts.wal_storage = device_model.storage();
    index_opts.wal_clock = runtime.clock();
    index_opts.wal_commit_scheduler = runtime.completionScheduler();
    index_opts.model_wal_commit_backend_completions = true;
    return index_opts;
}

fn fixtureOptionsFromPersistentOptions(opts: PersistentIndexOptions) persistent_sim_fixture.Options {
    return .{
        .main_no_sync = opts.main_no_sync,
        .main_no_meta_sync = opts.main_no_meta_sync,
        .wal_no_sync = opts.wal_no_sync,
        .main_commit_backend = switch (opts.main_commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
        .wal_commit_backend = switch (opts.wal_commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
    };
}

fn persistentSimSummaryFromIndex(alloc: Allocator, pi: *PersistentIndex) !PersistentSimSummary {
    const ranges = try pi.activeSegmentRanges(alloc);
    defer {
        for (ranges) |*range| range.deinit(alloc);
        alloc.free(ranges);
    }

    const snap = pi.snapshot();
    return .{
        .doc_count = snap.liveDocCount(),
        .segment_count = ranges.len,
        .alpha_hits = try persistentSearchHitCount(alloc, snap, "alpha"),
        .beta_hits = try persistentSearchHitCount(alloc, snap, "beta"),
        .gamma_hits = try persistentSearchHitCount(alloc, snap, "gamma"),
    };
}

fn persistentSearchHitCount(alloc: Allocator, snap: *index_mod.IndexSnapshot, term: []const u8) !usize {
    const results = try snap.search(alloc, "body", &.{term}, 32);
    defer alloc.free(results.hits);
    return @intCast(results.total_count);
}

fn expectedPersistentSummary(actions: []const PersistentSimAction) PersistentSimSummary {
    var summary: PersistentSimSummary = .{
        .doc_count = 0,
        .segment_count = 0,
        .alpha_hits = 0,
        .beta_hits = 0,
        .gamma_hits = 0,
    };
    for (actions) |action| {
        switch (action) {
            .reopen => {},
            .index_segment => |spec| switch (spec) {
                .alpha => {
                    summary.doc_count += 1;
                    summary.segment_count += 1;
                    summary.alpha_hits += 1;
                },
                .beta => {
                    summary.doc_count += 1;
                    summary.segment_count += 1;
                    summary.beta_hits += 1;
                },
                .gamma_pair => {
                    summary.doc_count += 2;
                    summary.segment_count += 1;
                    summary.gamma_hits += 2;
                },
                .alpha_beta_pair => {
                    summary.doc_count += 2;
                    summary.segment_count += 1;
                    summary.alpha_hits += 1;
                    summary.beta_hits += 1;
                },
            },
        }
    }
    return summary;
}

fn expectPersistentSummaryFields(
    fixture_name: []const u8,
    opts: persistent_sim_fixture.Options,
    summary: PersistentSimSummary,
) !void {
    if (opts.expected_doc_count) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_doc_count", expected, summary.doc_count);
    }
    if (opts.expected_segment_count) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_segment_count", expected, summary.segment_count);
    }
    if (opts.expected_alpha_hits) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_alpha_hits", expected, summary.alpha_hits);
    }
    if (opts.expected_beta_hits) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_beta_hits", expected, summary.beta_hits);
    }
    if (opts.expected_gamma_hits) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_gamma_hits", expected, summary.gamma_hits);
    }
}

fn expectPersistentSummariesEqual(
    fixture_name: []const u8,
    expected: PersistentSimSummary,
    actual: PersistentSimSummary,
) !void {
    try sim_fixture.expectFieldEqual(fixture_name, "expected_doc_count", expected.doc_count, actual.doc_count);
    try sim_fixture.expectFieldEqual(fixture_name, "expected_segment_count", expected.segment_count, actual.segment_count);
    try sim_fixture.expectFieldEqual(fixture_name, "expected_alpha_hits", expected.alpha_hits, actual.alpha_hits);
    try sim_fixture.expectFieldEqual(fixture_name, "expected_beta_hits", expected.beta_hits, actual.beta_hits);
    try sim_fixture.expectFieldEqual(fixture_name, "expected_gamma_hits", expected.gamma_hits, actual.gamma_hits);
}

fn expectPersistentCrashOutcome(
    fixture_name: []const u8,
    opts: persistent_sim_fixture.Options,
    outcome: PersistentCrashOutcome,
) !void {
    if (opts.expected_outcome) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_outcome", expected, outcome);
    }
}

fn persistentSimSegment(alloc: Allocator, spec: PersistentSimSegmentSpec, step: usize) ![]u8 {
    return switch (spec) {
        .alpha => blk: {
            const doc_id = try std.fmt.allocPrint(alloc, "doc:alpha:{d}", .{step});
            defer alloc.free(doc_id);
            break :blk try buildSimpleSegment(alloc, doc_id, "alpha");
        },
        .beta => blk: {
            const doc_id = try std.fmt.allocPrint(alloc, "doc:beta:{d}", .{step});
            defer alloc.free(doc_id);
            break :blk try buildSimpleSegment(alloc, doc_id, "beta");
        },
        .gamma_pair => blk: {
            const doc_id_a = try std.fmt.allocPrint(alloc, "doc:gamma:{d}:0", .{step});
            defer alloc.free(doc_id_a);
            const doc_id_b = try std.fmt.allocPrint(alloc, "doc:gamma:{d}:1", .{step});
            defer alloc.free(doc_id_b);
            break :blk try buildMultiDocSegment(alloc, &.{
                .{ .doc_id = doc_id_a, .term = "gamma" },
                .{ .doc_id = doc_id_b, .term = "gamma" },
            });
        },
        .alpha_beta_pair => blk: {
            const doc_id_a = try std.fmt.allocPrint(alloc, "doc:mix:{d}:a", .{step});
            defer alloc.free(doc_id_a);
            const doc_id_b = try std.fmt.allocPrint(alloc, "doc:mix:{d}:b", .{step});
            defer alloc.free(doc_id_b);
            break :blk try buildMultiDocSegment(alloc, &.{
                .{ .doc_id = doc_id_a, .term = "alpha" },
                .{ .doc_id = doc_id_b, .term = "beta" },
            });
        },
    };
}

fn applyPersistentReplayAction(pi: *PersistentIndex, alloc: Allocator, action: PersistentSimAction, step: usize) !void {
    switch (action) {
        .reopen => return,
        .index_segment => |spec| {
            const segment = try persistentSimSegment(alloc, spec, step);
            defer alloc.free(segment);
            try pi.indexSegment(segment);
        },
    }
}

fn replayPersistentSimActionsAtPath(
    alloc: Allocator,
    path: [*:0]const u8,
    opts: PersistentIndexOptions,
    actions: []const PersistentSimAction,
) !PersistentSimSummary {
    _ = path;
    var pi = try PersistentIndex.open(alloc, opts);
    var pi_open = true;
    defer if (pi_open) pi.close();

    for (actions, 0..) |action, step| {
        switch (action) {
            .reopen => {
                pi.close();
                pi_open = false;
                pi = try PersistentIndex.open(alloc, opts);
                pi_open = true;
            },
            else => try applyPersistentReplayAction(&pi, alloc, action, step),
        }
    }

    pi.close();
    pi_open = false;
    pi = try PersistentIndex.open(alloc, opts);
    pi_open = true;
    return try persistentSimSummaryFromIndex(alloc, &pi);
}

fn applyCommittedPersistentActionAtPath(
    alloc: Allocator,
    path: [*:0]const u8,
    opts: PersistentIndexOptions,
    step: usize,
    action: PersistentSimAction,
) !void {
    _ = path;
    var pi = try PersistentIndex.open(alloc, opts);
    defer pi.close();
    try applyPersistentReplayAction(&pi, alloc, action, step);
}

fn persistentSimOptionsAtPath(path: [*:0]const u8, opts: PersistentIndexOptions) PersistentIndexOptions {
    var copy = opts;
    copy.path = path;
    return copy;
}

fn persistTmpPathWithSuffix(buf: []u8, suffix: []const u8) [*:0]const u8 {
    const base = "/tmp/antfly-persist-test-";
    var random: [16]u8 = undefined;
    std.testing.io.random(&random);
    const nonce = @atomicRmw(u64, &persist_tmp_nonce, .Add, 1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "{s}{x}-{d}-{s}\x00", .{ base, random, nonce, suffix }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn persistentReplayArtifactPath(buf: []u8, suffix: []const u8) []const u8 {
    const base = "/tmp/antfly-persistent-replay-";
    var random: [16]u8 = undefined;
    std.testing.io.random(&random);
    const nonce = @atomicRmw(u64, &persist_tmp_nonce, .Add, 1, .monotonic);
    return std.fmt.bufPrint(buf, "{s}{x}-{d}-{s}.fixture", .{ base, random, nonce, suffix }) catch unreachable;
}

fn writePersistentReplayFixtureArtifact(
    alloc: Allocator,
    opts: PersistentIndexOptions,
    case_label: []const u8,
    seed: u64,
    expectation_note: []const u8,
    summary: PersistentSimSummary,
    actions: []const PersistentSimAction,
) !?[]u8 {
    var path_buf: [256]u8 = undefined;
    const artifact_path = persistentReplayArtifactPath(&path_buf, case_label);
    const path = try alloc.dupe(u8, artifact_path);
    errdefer alloc.free(path);

    const normalized = try persistent_sim_fixture.renderReplayArtifact(
        alloc,
        blk: {
            var fixture_opts = fixtureOptionsFromPersistentOptions(opts);
            fixture_opts.expected_doc_count = summary.doc_count;
            fixture_opts.expected_segment_count = summary.segment_count;
            fixture_opts.expected_alpha_hits = summary.alpha_hits;
            fixture_opts.expected_beta_hits = summary.beta_hits;
            fixture_opts.expected_gamma_hits = summary.gamma_hits;
            break :blk fixture_opts;
        },
        case_label,
        seed,
        expectation_note,
        actions,
    );
    defer alloc.free(normalized);

    try sim_fixture.writeArtifact(std.testing.io, .cwd(), path, normalized, false);
    return path;
}

fn printPersistentAction(action: PersistentSimAction) !void {
    const line = try persistent_sim_fixture.renderAction(std.testing.allocator, action);
    defer std.testing.allocator.free(line);
    std.debug.print("    {s}\n", .{line});
}

fn reportReducedPersistentSchedule(
    alloc: Allocator,
    opts: PersistentIndexOptions,
    case_label: []const u8,
    seed: u64,
    actions: []const PersistentSimAction,
) !void {
    const Replayer = struct {
        alloc: Allocator,
        opts: PersistentIndexOptions,
        case_label: []const u8,

        pub fn replay(self: @This(), candidate: []const PersistentSimAction) !void {
            const expected = expectedPersistentSummary(candidate);
            var path_buf: [256]u8 = undefined;
            const tmp_path = persistTmpPathWithSuffix(&path_buf, "sim-reduce");
            defer cleanupPersistDir(tmp_path);
            const actual = try replayPersistentSimActionsAtPath(self.alloc, tmp_path, persistentSimOptionsAtPath(tmp_path, self.opts), candidate);
            try expectPersistentSummariesEqual(self.case_label, expected, actual);
        }
    };

    const reduced = try sim_fixture.reduceFailingSequence(
        PersistentSimAction,
        alloc,
        actions,
        Replayer{ .alloc = alloc, .opts = opts, .case_label = case_label },
    );
    defer alloc.free(reduced);

    const summary = expectedPersistentSummary(reduced);
    const artifact_path = writePersistentReplayFixtureArtifact(
        alloc,
        opts,
        case_label,
        seed,
        "expected persistent index replay to preserve WAL-backed segments across reopen cycles",
        summary,
        reduced,
    ) catch |err| blk: {
        std.debug.print("failed to write persistent replay artifact for {s}: {s}\n", .{ case_label, @errorName(err) });
        break :blk null;
    };
    defer if (artifact_path) |path| alloc.free(path);

    std.debug.print("reduced failing persistent schedule ({d} actions):\n", .{reduced.len});
    if (artifact_path) |path| std.debug.print("replay fixture: {s}\n", .{path});
    for (reduced) |action| try printPersistentAction(action);
}

fn randomPersistentAction(random: std.Random) PersistentSimAction {
    if (random.uintLessThan(u8, 5) == 0) return .reopen;
    const spec_index = random.uintLessThan(u8, 4);
    return .{ .index_segment = @fromBackingInt(@intCast(spec_index)) };
}

fn runPersistentReplayCase(
    alloc: Allocator,
    opts: PersistentIndexOptions,
    case_label: []const u8,
    seed: u64,
    steps: usize,
) !void {
    var prng = std.Random.DefaultPrng.init(seed);
    const random = prng.random();

    var actions = std.ArrayListUnmanaged(PersistentSimAction).empty;
    defer actions.deinit(alloc);

    for (0..steps) |_| {
        try actions.append(alloc, randomPersistentAction(random));
    }

    var path_buf: [256]u8 = undefined;
    const path = persistTmpPathWithSuffix(&path_buf, "sim-replay");
    defer cleanupPersistDir(path);

    const actual = replayPersistentSimActionsAtPath(alloc, path, persistentSimOptionsAtPath(path, opts), actions.items) catch |err| {
        reportReducedPersistentSchedule(alloc, opts, case_label, seed, actions.items) catch {};
        return err;
    };
    try expectPersistentSummariesEqual(case_label, expectedPersistentSummary(actions.items), actual);
}

fn replayPersistentFixtureFile(alloc: Allocator, name: []const u8) !void {
    const path = try std.fmt.allocPrint(alloc, "pkg/antfly-embedded/src/storage/persistent_sim_fixtures/{s}", .{name});
    defer alloc.free(path);

    const contents = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, alloc, .limited(64 * 1024));
    defer alloc.free(contents);

    var fixture = try persistent_sim_fixture.parseFixture(alloc, contents);
    defer fixture.deinit(alloc);

    var path_buf: [256]u8 = undefined;
    const tmp_path = persistTmpPathWithSuffix(&path_buf, "fixture");
    defer cleanupPersistDir(tmp_path);

    const opts = persistentSimOptionsToIndexOptions(tmp_path, fixture.opts);
    switch (fixture.mode) {
        .replay => {
            const summary = try replayPersistentSimActionsAtPath(alloc, tmp_path, opts, fixture.actions);
            try expectPersistentSummaryFields(fixture.case_label orelse fixture.label orelse name, fixture.opts, summary);
        },
        .crash => try replayModeledPersistentFixtureFile(alloc, name),
    }
}

fn replayModeledPersistentFixtureFile(alloc: Allocator, name: []const u8) !void {
    const path = try std.fmt.allocPrint(alloc, "pkg/antfly-embedded/src/storage/persistent_sim_fixtures/{s}", .{name});
    defer alloc.free(path);

    const contents = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, alloc, .limited(64 * 1024));
    defer alloc.free(contents);

    var fixture = try persistent_sim_fixture.parseFixture(alloc, contents);
    defer fixture.deinit(alloc);

    var runtime = storage_sim.Runtime.init(alloc);
    defer runtime.deinit();
    var device_model = storage_sim.ModeledDevice.init(alloc);
    defer device_model.deinit();

    const modeled_path: [*:0]const u8 = "/persistent-modeled-fixture";
    const opts = persistentModeledOptionsToIndexOptions(modeled_path, fixture.opts, &device_model, &runtime);
    switch (fixture.mode) {
        .replay => {
            const summary = try replayPersistentSimActionsAtPath(alloc, modeled_path, opts, fixture.actions);
            try expectPersistentSummaryFields(fixture.case_label orelse fixture.label orelse name, fixture.opts, summary);
        },
        .crash => {
            const outcome = try replayModeledPersistentCrashFixture(
                alloc,
                modeled_path,
                opts,
                fixture.case_label orelse fixture.label orelse name,
                fixture.prelude_actions,
                fixture.crash_action orelse return error.InvalidFixture,
                &device_model,
            );
            try expectPersistentCrashOutcome(fixture.case_label orelse fixture.label orelse name, fixture.opts, outcome);
        },
    }
}

fn replayModeledPersistentCrashFixture(
    alloc: Allocator,
    path: [*:0]const u8,
    opts: PersistentIndexOptions,
    case_label: []const u8,
    prelude_actions: []const PersistentSimAction,
    crash_action: PersistentSimAction,
    device_model: *storage_sim.ModeledDevice,
) !PersistentCrashOutcome {
    _ = try replayPersistentSimActionsAtPath(alloc, path, opts, prelude_actions);
    try applyCommittedPersistentActionAtPath(alloc, path, opts, prelude_actions.len, crash_action);
    try device_model.device().crash();

    const actual = try replayPersistentSimActionsAtPath(alloc, path, opts, &.{});
    const full_actions = try alloc.alloc(PersistentSimAction, prelude_actions.len + 1);
    defer alloc.free(full_actions);
    @memcpy(full_actions[0..prelude_actions.len], prelude_actions);
    full_actions[prelude_actions.len] = crash_action;
    try expectPersistentSummariesEqual(case_label, expectedPersistentSummary(full_actions), actual);
    return .committed;
}

fn runPersistentReplayFixtures(alloc: Allocator) !void {
    var fixtures_dir = std.Io.Dir.cwd().openDir(std.testing.io, "pkg/antfly-embedded/src/storage/persistent_sim_fixtures", .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer fixtures_dir.close(std.testing.io);

    var fixture_names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (fixture_names.items) |name| alloc.free(name);
        fixture_names.deinit(alloc);
    }

    var walker = try fixtures_dir.walk(alloc);
    defer walker.deinit();

    while (try walker.next(std.testing.io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.path, ".fixture")) continue;
        try fixture_names.append(alloc, try alloc.dupe(u8, entry.path));
    }

    stable_sort.sort([]u8, fixture_names.items, {}, struct {
        fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);

    for (fixture_names.items) |name| try replayPersistentFixtureFile(alloc, name);
}

fn runModeledPersistentFixtures(alloc: Allocator) !void {
    var fixtures_dir = std.Io.Dir.cwd().openDir(std.testing.io, "pkg/antfly-embedded/src/storage/persistent_sim_fixtures", .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer fixtures_dir.close(std.testing.io);

    var fixture_names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (fixture_names.items) |name| alloc.free(name);
        fixture_names.deinit(alloc);
    }

    var walker = try fixtures_dir.walk(alloc);
    defer walker.deinit();

    while (try walker.next(std.testing.io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.path, ".fixture")) continue;
        try fixture_names.append(alloc, try alloc.dupe(u8, entry.path));
    }

    stable_sort.sort([]u8, fixture_names.items, {}, struct {
        fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);

    for (fixture_names.items) |name| try replayModeledPersistentFixtureFile(alloc, name);
}

fn runModeledPersistentReplayCase(
    alloc: Allocator,
    case_label: []const u8,
    seed: u64,
    steps: usize,
) !void {
    var runtime = storage_sim.Runtime.init(alloc);
    defer runtime.deinit();
    var device_model = storage_sim.ModeledDevice.init(alloc);
    defer device_model.deinit();

    var prng = std.Random.DefaultPrng.init(seed);
    const random = prng.random();

    var actions = std.ArrayListUnmanaged(PersistentSimAction).empty;
    defer actions.deinit(alloc);
    for (0..steps) |_| {
        try actions.append(alloc, randomPersistentAction(random));
    }

    const path: [*:0]const u8 = "/persistent-modeled-sim";
    const opts = persistentModeledOptionsToIndexOptions(path, .{
        .main_commit_backend = .async_io,
        .wal_commit_backend = .worker_thread,
    }, &device_model, &runtime);
    const actual = try replayPersistentSimActionsAtPath(alloc, path, opts, actions.items);
    try device_model.device().crash();
    const reopened = try replayPersistentSimActionsAtPath(alloc, path, opts, &.{});
    try expectPersistentSummariesEqual(case_label, actual, reopened);
    try expectPersistentSummariesEqual(case_label, expectedPersistentSummary(actions.items), reopened);
}

fn crashReopenModeledPersistentIndex(
    alloc: Allocator,
    pi: *PersistentIndex,
    device_model: *storage_sim.ModeledDevice,
    opts: PersistentIndexOptions,
) !void {
    pi.close();
    try device_model.device().crash();
    pi.* = try PersistentIndex.open(alloc, opts);
}

/// Narrow live-world seam for the common VOPR adapter. It deliberately owns
/// the same modeled device/runtime and real PersistentIndex used by the
/// focused fixture suite; exploration policy remains outside this domain.
pub const VoprHarness = struct {
    alloc: Allocator,
    runtime: storage_sim.Runtime,
    device_model: storage_sim.ModeledDevice,
    opts: PersistentIndexOptions,
    index: PersistentIndex,
    index_open: bool,
    actions: std.ArrayListUnmanaged(VoprAction) = .empty,
    recovered: bool = false,

    pub fn init(alloc: Allocator) !*VoprHarness {
        const self = try alloc.create(VoprHarness);
        errdefer alloc.destroy(self);
        self.alloc = alloc;
        self.runtime = storage_sim.Runtime.init(alloc);
        errdefer self.runtime.deinit();
        self.device_model = storage_sim.ModeledDevice.init(alloc);
        errdefer self.device_model.deinit();
        self.opts = persistentModeledOptionsToIndexOptions("/persistent-vopr", .{
            .main_commit_backend = .async_io,
            .wal_commit_backend = .worker_thread,
        }, &self.device_model, &self.runtime);
        self.index = try PersistentIndex.open(alloc, self.opts);
        self.index_open = true;
        self.actions = .empty;
        self.recovered = false;
        return self;
    }

    pub fn deinit(self: *VoprHarness) void {
        if (self.index_open) self.index.close();
        self.actions.deinit(self.alloc);
        self.device_model.deinit();
        self.runtime.deinit();
        const alloc = self.alloc;
        self.* = undefined;
        alloc.destroy(self);
    }

    pub fn apply(self: *VoprHarness, action: VoprAction) !void {
        const step = self.actions.items.len;
        switch (action) {
            .reopen => try self.reopen(),
            else => try applyPersistentReplayAction(&self.index, self.alloc, action, step),
        }
        try self.actions.append(self.alloc, action);
    }

    pub fn crashAndRecover(self: *VoprHarness) !void {
        self.index.close();
        self.index_open = false;
        try self.device_model.device().crash();
        self.index = try PersistentIndex.open(self.alloc, self.opts);
        self.index_open = true;
        self.recovered = true;
    }

    pub fn summary(self: *VoprHarness) !VoprSummary {
        return persistentSimSummaryFromIndex(self.alloc, &self.index);
    }

    pub fn expected(self: *const VoprHarness) VoprSummary {
        return expectedPersistentSummary(self.actions.items);
    }

    fn reopen(self: *VoprHarness) !void {
        self.index.close();
        self.index_open = false;
        self.index = try PersistentIndex.open(self.alloc, self.opts);
        self.index_open = true;
    }
};

fn buildCompactedTextSegment(alloc: Allocator) ![]u8 {
    return try buildMultiDocSegment(alloc, &.{
        .{ .doc_id = "doc:a", .term = "fresh" },
        .{ .doc_id = "doc:b", .term = "beta" },
    });
}

fn seedTextCompactionInputs(pi: *PersistentIndex, alloc: Allocator) !void {
    const stale = try buildSimpleSegment(alloc, "doc:a", "stale");
    defer alloc.free(stale);
    try pi.indexSegment(stale);

    const beta = try buildSimpleSegment(alloc, "doc:b", "beta");
    defer alloc.free(beta);
    try pi.indexSegment(beta);
}

fn expectPersistentTextCompactionView(
    alloc: Allocator,
    pi: *PersistentIndex,
    expected_segments: usize,
    stale_hits: usize,
    fresh_hits: usize,
    beta_hits: usize,
) !void {
    const ranges = try pi.activeSegmentRanges(alloc);
    defer {
        for (ranges) |*range| range.deinit(alloc);
        alloc.free(ranges);
    }

    const snap = pi.snapshot();
    try std.testing.expectEqual(@as(u32, 2), snap.liveDocCount());
    try std.testing.expectEqual(expected_segments, ranges.len);
    try std.testing.expectEqual(stale_hits, try persistentSearchHitCount(alloc, snap, "stale"));
    try std.testing.expectEqual(fresh_hits, try persistentSearchHitCount(alloc, snap, "fresh"));
    try std.testing.expectEqual(beta_hits, try persistentSearchHitCount(alloc, snap, "beta"));
}

fn expectModeledPersistentReplaceError(result: anyerror!void) !void {
    result catch |err| switch (err) {
        error.InjectedWriteFault, error.InjectedSyncFault => return,
        else => return err,
    };
    return error.TestExpectedError;
}

test "persistent modeled full-text compaction publish faults stay green" {
    const alloc = std.testing.allocator;

    {
        var runtime = storage_sim.Runtime.init(alloc);
        defer runtime.deinit();
        var device_model = storage_sim.ModeledDevice.init(alloc);
        defer device_model.deinit();

        const path: [*:0]const u8 = "/persistent-text-compaction-segment-write-fault";
        const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
        var pi = try PersistentIndex.open(alloc, opts);
        defer pi.close();

        try seedTextCompactionInputs(&pi, alloc);
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);
        try expectPersistentTextCompactionView(alloc, &pi, 2, 1, 0, 1);

        const compacted = try buildCompactedTextSegment(alloc);
        defer alloc.free(compacted);
        try device_model.injectWriteFailureForPathContains(".seg");
        try expectModeledPersistentReplaceError(pi.replaceSegments(&.{ 1, 2 }, compacted));
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);
        try expectPersistentTextCompactionView(alloc, &pi, 2, 1, 0, 1);
    }

    {
        var runtime = storage_sim.Runtime.init(alloc);
        defer runtime.deinit();
        var device_model = storage_sim.ModeledDevice.init(alloc);
        defer device_model.deinit();

        const path: [*:0]const u8 = "/persistent-text-compaction-catalog-sync-fault";
        const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
        var pi = try PersistentIndex.open(alloc, opts);
        defer pi.close();

        try seedTextCompactionInputs(&pi, alloc);
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);

        const compacted = try buildCompactedTextSegment(alloc);
        defer alloc.free(compacted);
        try device_model.injectSyncFailureForPathContains("/index/");
        try expectModeledPersistentReplaceError(pi.replaceSegments(&.{ 1, 2 }, compacted));
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);
        try expectPersistentTextCompactionView(alloc, &pi, 2, 1, 0, 1);
    }

    {
        var runtime = storage_sim.Runtime.init(alloc);
        defer runtime.deinit();
        var device_model = storage_sim.ModeledDevice.init(alloc);
        defer device_model.deinit();

        const path: [*:0]const u8 = "/persistent-text-compaction-after-catalog-publish";
        const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
        var pi = try PersistentIndex.open(alloc, opts);
        defer pi.close();

        try seedTextCompactionInputs(&pi, alloc);
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);

        const compacted = try buildCompactedTextSegment(alloc);
        defer alloc.free(compacted);
        const retired_path = try pi.segment_files.?.pathAlloc(1);
        defer alloc.free(retired_path);
        try pi.replaceSegmentsCatalogOnlyForTest(&.{ 1, 2 }, compacted);
        pi.prepareForCrashRollback();
        try device_model.device().crash();
        pi.abandonAfterCrash();

        // The first writable owner sees the durable retirement marker, but its
        // initial unlink fails. The next ordinary segment publication must
        // retry from live-owner state rather than requiring another restart.
        try device_model.injectDeleteFailureForPathContains("1.seg");
        pi = try PersistentIndex.open(alloc, opts);
        try expectPersistentTextCompactionView(alloc, &pi, 1, 0, 1, 1);
        _ = try device_model.fileSize(retired_path);
        {
            var txn = try pi.beginReadMainTxn();
            defer txn.abort();
            const retired_key = retiredSegmentMetaKey(1);
            _ = try txn.get(.meta, &retired_key);
        }

        const followup = try buildSimpleSegment(alloc, "doc:followup", "followup");
        defer alloc.free(followup);
        try pi.indexSegment(followup);
        try std.testing.expectError(error.FileNotFound, device_model.fileSize(retired_path));
        {
            var txn = try pi.beginReadMainTxn();
            defer txn.abort();
            const retired_key = retiredSegmentMetaKey(1);
            try std.testing.expectError(error.NotFound, txn.get(.meta, &retired_key));
        }
    }

    {
        var runtime = storage_sim.Runtime.init(alloc);
        defer runtime.deinit();
        var device_model = storage_sim.ModeledDevice.init(alloc);
        defer device_model.deinit();

        const path: [*:0]const u8 = "/persistent-text-compaction-cleanup-fault";
        const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
        var pi = try PersistentIndex.open(alloc, opts);
        defer pi.close();

        try seedTextCompactionInputs(&pi, alloc);
        try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);

        const compacted = try buildCompactedTextSegment(alloc);
        defer alloc.free(compacted);
        const retired_path = try pi.segment_files.?.pathAlloc(1);
        defer alloc.free(retired_path);
        try device_model.injectDeleteFailureForPathContains("1.seg");
        try pi.replaceSegments(&.{ 1, 2 }, compacted);
        try std.testing.expect(pi.runRetirementStep());
        _ = try device_model.fileSize(retired_path);
        {
            var txn = try pi.beginReadMainTxn();
            defer txn.abort();
            const retired_key = retiredSegmentMetaKey(1);
            _ = try txn.get(.meta, &retired_key);
        }
        pi.prepareForCrashRollback();
        try device_model.device().crash();
        pi.abandonAfterCrash();
        pi = try PersistentIndex.open(alloc, opts);
        try expectPersistentTextCompactionView(alloc, &pi, 1, 0, 1, 1);
        try std.testing.expectError(error.FileNotFound, device_model.fileSize(retired_path));
        {
            var txn = try pi.beginReadMainTxn();
            defer txn.abort();
            const retired_key = retiredSegmentMetaKey(1);
            try std.testing.expectError(error.NotFound, txn.get(.meta, &retired_key));
        }
    }
}

test "persistent modeled reset publishes before reclamation and fences crash cleanup" {
    const alloc = std.testing.allocator;
    var runtime = storage_sim.Runtime.init(alloc);
    defer runtime.deinit();
    var device_model = storage_sim.ModeledDevice.init(alloc);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/persistent-reset-crash-fence";
    const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
    var pi = try PersistentIndex.open(alloc, opts);
    defer pi.close();

    const segment = try buildSimpleSegment(alloc, "doc:old", "old");
    defer alloc.free(segment);
    try pi.indexSegment(segment);
    try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);

    const retained = pi.acquireSnapshot();
    var retained_open = true;
    defer if (retained_open) retained.release();
    const retired_path = try pi.segment_files.?.pathAlloc(1);
    defer alloc.free(retired_path);

    try pi.resetAllForRebuild();
    try std.testing.expectEqual(@as(u32, 0), pi.snapshot().liveDocCount());

    // Fence callbacks before rollback. The modeled device restores the old
    // durable directory entry, and releasing the pre-reset snapshot afterward
    // must not delete that restored generation's file.
    pi.prepareForCrashRollback();
    try device_model.device().crash();
    _ = try device_model.fileSize(retired_path);
    pi.abandonAfterCrash();
    retained.release();
    retained_open = false;
    _ = try device_model.fileSize(retired_path);

    pi = try PersistentIndex.open(alloc, opts);
    try std.testing.expectEqual(@as(u32, 0), pi.snapshot().liveDocCount());
    try std.testing.expectError(error.FileNotFound, device_model.fileSize(retired_path));
    var txn = try pi.beginReadMainTxn();
    defer txn.abort();
    const retired_key = retiredSegmentMetaKey(1);
    try std.testing.expectError(error.NotFound, txn.get(.meta, &retired_key));
}

test "persistent modeled reset commit failure preserves the published generation" {
    const alloc = std.testing.allocator;
    var runtime = storage_sim.Runtime.init(alloc);
    defer runtime.deinit();
    var device_model = storage_sim.ModeledDevice.init(alloc);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/persistent-reset-catalog-fault";
    const opts = persistentModeledOptionsToIndexOptions(path, .{}, &device_model, &runtime);
    var pi = try PersistentIndex.open(alloc, opts);
    defer pi.close();

    const segment = try buildSimpleSegment(alloc, "doc:old", "old");
    defer alloc.free(segment);
    try pi.indexSegment(segment);
    try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);

    const old_path = try pi.segment_files.?.pathAlloc(1);
    defer alloc.free(old_path);
    try device_model.injectSyncFailureForPathContains("/index/");
    try expectModeledPersistentReplaceError(pi.resetAllForRebuild());
    try std.testing.expectEqual(@as(u32, 1), pi.snapshot().liveDocCount());
    _ = try device_model.fileSize(old_path);

    try crashReopenModeledPersistentIndex(alloc, &pi, &device_model, opts);
    try std.testing.expectEqual(@as(u32, 1), pi.snapshot().liveDocCount());
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(alloc, pi.snapshot(), "old"));
    _ = try device_model.fileSize(old_path);
}

fn runPersistentSoak(alloc: Allocator) !void {
    try runPersistentReplayCase(alloc, .{ .path = "" }, "persistent-soak-default-a", 0xA17F_B201, 72);
    try runPersistentReplayCase(alloc, .{ .path = "" }, "persistent-soak-default-b", 0xA17F_B202, 72);
    try runPersistentReplayCase(
        alloc,
        .{ .path = "", .main_commit_backend = .async_io, .wal_commit_backend = .worker_thread },
        "persistent-soak-async-main",
        0xA17F_B203,
        60,
    );
}

test "persistent sim workloads stay green" {
    const alloc = std.testing.allocator;
    try runPersistentReplayCase(alloc, .{ .path = "" }, "persistent-default", 0xA17F_B001, 16);
    try runPersistentReplayCase(alloc, .{ .path = "", .main_commit_backend = .async_io, .wal_commit_backend = .worker_thread }, "persistent-async-main", 0xA17F_B002, 14);
}

test "persistent replay fixtures stay green" {
    try runPersistentReplayFixtures(std.testing.allocator);
}

test "persistent modeled replay fixtures stay green" {
    try runModeledPersistentFixtures(std.testing.allocator);
}

test "persistent modeled sim workload stays green" {
    try runModeledPersistentReplayCase(std.testing.allocator, "persistent-modeled-sim", 0xA17F_B501, 18);
}

test "persistent sim soak stays green" {
    if (!storage_sim_soak) return;
    try runPersistentSoak(std.testing.allocator);
}

test "persistent rebuild page publishes segments and cursor atomically across reopen" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();
        var page: PersistentIndex.RebuildPage = .{ .index = &pi, .cursor = "doc2" };
        defer page.deinit();
        try page.begin();
        const first = try buildSimpleSegment(alloc, "doc1", "hello");
        defer alloc.free(first);
        const second = try buildSimpleSegment(alloc, "doc2", "world");
        defer alloc.free(second);
        try pi.indexSegment(first);
        try pi.indexSegment(second);
        try std.testing.expectEqual(@as(u32, 0), pi.snapshot().liveDocCount());
        try std.testing.expect((try pi.rebuildCursorAlloc(alloc)) == null);
        try page.commit();
        try std.testing.expectEqual(@as(u32, 2), pi.snapshot().liveDocCount());
        try std.testing.expectEqual(@as(u64, 2), pi.snapshot().global_total_field_len.get("body").?);
        const cursor = (try pi.rebuildCursorAlloc(alloc)).?;
        defer alloc.free(cursor);
        try std.testing.expectEqualStrings("doc2", cursor);
        // Aborting a later partial page must not publish any of its segments.
        var aborted: PersistentIndex.RebuildPage = .{ .index = &pi, .cursor = "doc3" };
        defer aborted.deinit();
        try aborted.begin();
        const third = try buildSimpleSegment(alloc, "doc3", "aborted");
        defer alloc.free(third);
        try pi.indexSegment(third);
    }
    {
        var pi = try PersistentIndex.open(alloc, .{ .path = path });
        defer pi.close();
        try std.testing.expectEqual(@as(u32, 2), pi.snapshot().liveDocCount());
        try std.testing.expectEqual(@as(u64, 2), pi.snapshot().global_total_field_len.get("body").?);
        const cursor = (try pi.rebuildCursorAlloc(alloc)).?;
        defer alloc.free(cursor);
        try std.testing.expectEqualStrings("doc2", cursor);
        var appended: PersistentIndex.RebuildPage = .{ .index = &pi, .cursor = "doc3" };
        defer appended.deinit();
        try appended.begin();
        const third = try buildSimpleSegment(alloc, "doc3", "committed");
        defer alloc.free(third);
        try pi.indexSegment(third);
        try appended.commit();
        try std.testing.expectEqual(@as(u32, 3), pi.snapshot().liveDocCount());
        try std.testing.expectEqual(@as(u64, 3), pi.snapshot().global_total_field_len.get("body").?);
        // Filtered pages can advance the cursor without an output segment.
        var empty: PersistentIndex.RebuildPage = .{ .index = &pi, .cursor = "doc4" };
        defer empty.deinit();
        try empty.begin();
        try empty.commit();
        const advanced = (try pi.rebuildCursorAlloc(alloc)).?;
        defer alloc.free(advanced);
        try std.testing.expectEqualStrings("doc4", advanced);
        try std.testing.expectEqual(@as(u32, 3), pi.snapshot().liveDocCount());
        try std.testing.expectEqual(@as(u64, 3), pi.snapshot().global_total_field_len.get("body").?);
    }
}

test "persistent rebuild page publication scaling benchmark" {
    if (!envEnabled("ANTFLY_BENCH_REBUILD_PAGE")) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    for ([_]usize{ 16_384, 65_536, 131_072 }) |count| {
        for ([_]bool{ false, true }) |atomic_page| {
            var path_buf: [256]u8 = undefined;
            const path = persistTmpPath(&path_buf);
            defer cleanupPersistDir(path);
            var pi = try PersistentIndex.open(alloc, .{ .path = path });
            defer pi.close();
            var elapsed_ns: u64 = 0;
            var start: usize = 0;
            while (start < count) : (start += 256) {
                const segment = try buildHighFrequencyKeywordSegmentRange(alloc, start, 256);
                defer alloc.free(segment);
                var keys: [256][32]u8 = undefined;
                var ids: [256][]const u8 = undefined;
                for (&ids, 0..) |*id, i| id.* = try std.fmt.bufPrint(&keys[i], "doc:{d}", .{start + i});
                const began = platform_time.monotonicNs();
                if (atomic_page) {
                    var page: PersistentIndex.RebuildPage = .{ .index = &pi, .cursor = ids[255] };
                    defer page.deinit();
                    try page.begin();
                    try pi.indexSegment(segment);
                    try page.commit();
                } else {
                    const deleted = try pi.deleteByIdsTracked(&ids);
                    defer pi.freeDeleteInfos(deleted);
                    try pi.indexSegment(segment);
                }
                elapsed_ns += platform_time.monotonicNs() - began;
            }
            try std.testing.expectEqual(@as(u32, @intCast(count)), pi.snapshot().liveDocCount());
            std.debug.print("rebuild_page_bench docs={} atomic={} publication_ns={} segments={}\n", .{ count, atomic_page, elapsed_ns, count / 256 });
        }
    }
}

test "lite persistent owned publication merge recovery and retained snapshot ownership without mapping" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/persistent-mapped.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    var docs_closed = false;
    defer if (!docs_closed) docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    // Model a leased backend whose atomic writer only provides finish().
    // Neither writer publication nor storage reopening has a mapping callback.
    const PlainWriter = struct {
        allocator: Allocator,
        inner: storage_io.AtomicWriteSink,
        const vtable: storage_io.AtomicWriteSink.VTable = .{
            .len = len,
            .append_slice = append,
            .write_at = writeAt,
            .crc32_prefix = prefix,
            .crc32_range = range,
            .finish = finish,
            .abort = abort,
        };
        fn begin(ptr: *anyopaque, alloc: Allocator, output: []const u8) !storage_io.AtomicWriteSink {
            const self = try alloc.create(@This());
            errdefer alloc.destroy(self);
            const original: *lite_indexes.Store = @ptrCast(@alignCast(ptr));
            self.* = .{ .allocator = alloc, .inner = try original.storage().beginAtomicWrite(alloc, output) };
            return .{ .ptr = self, .vtable = &vtable };
        }
        fn get(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn len(ptr: *anyopaque) usize {
            return get(ptr).inner.len();
        }
        fn append(ptr: *anyopaque, bytes: []const u8) !void {
            try get(ptr).inner.appendSlice(bytes);
        }
        fn writeAt(ptr: *anyopaque, offset: usize, bytes: []const u8) !void {
            try get(ptr).inner.writeAt(offset, bytes);
        }
        fn prefix(ptr: *anyopaque, length: usize) !u32 {
            return get(ptr).inner.crc32Prefix(length);
        }
        fn range(ptr: *anyopaque, offset: usize, length: usize) !u32 {
            return get(ptr).inner.crc32Range(offset, length);
        }
        fn finish(ptr: *anyopaque) !void {
            const self = get(ptr);
            defer self.allocator.destroy(self);
            try self.inner.finish();
        }
        fn abort(ptr: *anyopaque) void {
            const self = get(ptr);
            defer self.allocator.destroy(self);
            self.inner.abort();
        }
    };
    var source_storage = storage.storage();
    var source_vtable = source_storage.vtable.*;
    source_vtable.map_immutable_artifact = null;
    source_vtable.begin_atomic_write = PlainWriter.begin;
    source_storage.vtable = &source_vtable;
    const opts = PersistentIndexOptions{
        .path = "/lite-text",
        .io = std.testing.io,
        .main_lsm_storage = source_storage,
        .wal_storage = source_storage,
        .main_no_sync = true,
        .wal_no_sync = true,
    };
    var index = try PersistentIndex.open(a, opts);
    var index_closed = false;
    defer if (!index_closed) index.close();
    const first = try buildSimpleSegment(a, "doc:a", "alpha");
    defer a.free(first);
    const second = try buildSimpleSegment(a, "doc:b", "beta");
    defer a.free(second);
    const Builder = struct {
        bytes: []const u8,
        fn build(ptr: *anyopaque, sink: *segment_mod.SegmentSink) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try sink.appendSlice(self.bytes);
        }
    };
    var builder = Builder{ .bytes = first };
    _ = try index.indexSegmentFromSinkBuilder(&builder, Builder.build);
    try index.indexSegment(second);
    try std.testing.expect(index.supportsFileBackedSegmentArtifacts());
    const pinned = index.acquireSnapshot();
    defer pinned.release();
    try std.testing.expectEqual(@as(usize, 2), pinned.segments.len);
    for (pinned.segments) |segment| try std.testing.expect(segment.data == .native);
    const old_ids = [_]u64{ pinned.segments[0].id, pinned.segments[1].id };
    const prepared = try index.prepareMergedSegmentToFile(pinned, &.{ 0, 1 });
    try std.testing.expect(prepared[0].data == .native);
    try std.testing.expect(try index.replaceSegmentsIfActiveManyPrepared(&old_ids, prepared));
    try std.testing.expectEqual(@as(usize, 1), index.snapshot().segments.len);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "alpha"));
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "beta"));
    try index.syncMain(true);
    index.close();
    index_closed = true;
    // Reopen retains native ranges without a private file or full payload copy.
    index = try PersistentIndex.open(a, opts);
    index_closed = false;
    for (index.snapshot().segments) |segment| try std.testing.expect(segment.data == .native);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "alpha"));
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "beta"));
    index.close();
    index_closed = true;
    docs.close();
    docs_closed = true;
    // Export also uses the pinned native roots after both owners close.
    const export_root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/native-export", .{tmp.sub_path});
    defer a.free(export_root);
    var checkpoint = try PersistentIndex.NativeSegmentCheckpoint.init(pinned.retain(), "/unused-native-path", false);
    defer checkpoint.deinit();
    const exported_bytes = try checkpoint.materialize(a, std.testing.io, export_root, CancellationToken.none);
    try std.testing.expectEqual(@as(u64, first.len + second.len), exported_bytes);
    for (pinned.segments, 0..) |segment, i| {
        const exported_path = try std.fmt.allocPrint(a, "{s}/{d}.seg", .{ export_root, segment.id });
        defer a.free(exported_path);
        const contents = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, exported_path, a, .limited(1024 * 1024));
        defer a.free(contents);
        try std.testing.expectEqualSlices(u8, if (i == 0) first else second, contents);
    }
    // The old snapshot's exact artifact leases survive both owner closures.
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, pinned, "alpha"));
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, pinned, "beta"));
}

test "persistent reopen falls back to heap reads when foreign mapping is unavailable" {
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    const Foreign = struct {
        var map_calls: usize = 0;
        fn map(_: *anyopaque, _: Allocator, _: []const u8) anyerror!@import("../segment_source.zig").MappedArtifact {
            map_calls += 1;
            return error.MappedArtifactUnavailable;
        }
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            return @import("../runtime_callback_abi.zig").Boundary(storage_io.Storage.VTable).local_dispatch(contract, callback, args, output);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/mapping-fallback.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    var opts = PersistentIndexOptions{ .path = "/text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true };
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        const bytes = try buildSimpleSegment(a, "doc:a", "alpha");
        defer a.free(bytes);
        try index.indexSegment(bytes);
        try index.syncMain(true);
    }
    var foreign_storage = storage.storage();
    var vtable = foreign_storage.vtable.*;
    // Exercise the existing heap fallback on a provider without native leases.
    vtable.open_leased_immutable_source = null;
    vtable.map_immutable_artifact = Foreign.map;
    foreign_storage.vtable = &vtable;
    foreign_storage.boundary_dispatch = Foreign.dispatch;
    opts.main_lsm_storage = foreign_storage;
    opts.wal_storage = foreign_storage;
    opts.read_only = true;
    Foreign.map_calls = 0;
    var index = try PersistentIndex.open(a, opts);
    defer index.close();
    try std.testing.expectEqual(@as(usize, 1), Foreign.map_calls);
    try std.testing.expect(index.snapshot().segments[0].data == .heap);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "alpha"));
}

test "lite persistent mapped read only fallback preserves unwritable directory queries" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    // chmod requires a real directory fd; Linux path-only (O_PATH) handles
    // cannot be passed to fchmod.
    var tmp = std.testing.tmpDir(.{ .iterate = true });
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/readonly-persistent.aflite", .{tmp.sub_path});
    defer a.free(path);
    {
        var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
        defer docs.close();
        var storage = lite_indexes.Store.init(a, &docs);
        var index = try PersistentIndex.open(a, .{ .path = "/text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true });
        defer index.close();
        const bytes = try buildSimpleSegment(a, "doc:a", "alpha");
        defer a.free(bytes);
        try index.indexSegment(bytes);
        try index.syncMain(true);
    }
    var docs = try lite_docs.Store.openWithOptions(a, path, .{ .read_only = true, .io = std.testing.io });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    try tmp.dir.setPermissions(std.testing.io, .fromMode(0o555));
    defer tmp.dir.setPermissions(std.testing.io, .fromMode(0o700)) catch {};
    var index = try PersistentIndex.open(a, .{ .path = "/text", .io = std.testing.io, .read_only = true, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true });
    defer index.close();
    try std.testing.expect(index.snapshot().segments[0].data == .native);
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, index.snapshot(), "alpha"));
    try std.testing.expectEqual(@as(u64, 0), (try docs.reclamationStatus()).artifact_file_bytes);
}

test "lite persistent mapped range repair streams oversized navigation and keys" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/repair-mapped.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    var index = try PersistentIndex.open(a, .{ .path = "/text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true });
    defer index.close();
    var writer = segment_mod.SegmentWriter.init(a);
    defer writer.deinit();
    try writer.addStoredDoc("id", "body");
    const name = try a.alloc(u8, 60000);
    defer a.free(name);
    @memset(name, 'f');
    for (0..18) |i| {
        name[0] = @intCast(i + 1);
        _ = try writer.addField(name);
    }
    const min_key = try a.alloc(u8, 600000);
    defer a.free(min_key);
    const max_key = try a.alloc(u8, 600000);
    defer a.free(max_key);
    @memset(min_key, 'a');
    @memset(max_key, 'z');
    try writer.addDocKeyRange(min_key, max_key);
    const bytes = try writer.build();
    defer a.free(bytes);
    try index.indexSegment(bytes);
    const id = index.snapshot().segments[0].id;
    {
        var txn = try index.beginWriteMainTxn();
        errdefer txn.abort();
        const range_key = segmentRangeMetaKey(id);
        try txn.delete(.meta, &range_key);
        try txn.commit();
    }
    var txn = try index.beginReadMainTxn();
    defer txn.abort();
    var budget = @import("lite/test_allocator.zig").BudgetAllocator{ .backing = a, .limit = min_key.len + max_key.len + 1024 + 64 * 1024 };
    var range = try index.loadSegmentRange(&txn, budget.allocator(), id);
    defer range.deinit(budget.allocator());
    try std.testing.expectEqualSlices(u8, min_key, range.min_doc_key);
    try std.testing.expectEqualSlices(u8, max_key, range.max_doc_key);
    try std.testing.expectEqual(min_key.len + max_key.len, budget.live);
    try std.testing.expect(budget.peak <= budget.limit);
}

test "lite persistent mapped fifty thousand sorted documents stream postings and reopen" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/large-merge.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    const options = PersistentIndexOptions{ .path = "/text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true };
    var index = try PersistentIndex.open(a, options);
    var open = true;
    defer if (open) index.close();
    const Harness = struct {
        fn build(alloc: Allocator, parity: u32) ![]u8 {
            var segment = segment_mod.SegmentWriter.init(alloc);
            defer segment.deinit();
            var inverted = inverted_mod.InvertedIndexBuilder.init(alloc, .{});
            defer inverted.deinit();
            const typed = @import("../section/typed_doc_values.zig");
            var values = typed.TypedDocValuesWriter.init(alloc, .u64_val, 1024);
            defer values.deinit();
            for (0..25_000) |doc| {
                const rank = doc * 2 + parity;
                var key: [32]u8 = undefined;
                try segment.addStoredDoc(try std.fmt.bufPrint(&key, "doc-{d:0>5}", .{rank}), "");
                try inverted.addDocument(@intCast(doc), &.{.{ .term = "common", .freq = 3, .positions = &.{ 0, 2, 5 } }});
                try values.add(@intCast(doc), .{ .u64_val = rank });
            }
            const text = try inverted.build();
            defer alloc.free(text);
            const column = try values.build();
            defer alloc.free(column);
            try segment.addSection(try segment.addField("body"), .inverted_text, text);
            try segment.addSection(try segment.addField("rank"), .typed_doc_values, column);
            try segment.addIndexSortMetadata(&.{.{ .field = "rank", .desc = false }});
            return segment.build();
        }
        fn verify(alloc: Allocator, snapshot: *index_mod.IndexSnapshot) !void {
            try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
            const segment = &snapshot.segments[0];
            try std.testing.expect(segment.data == .native);
            try std.testing.expectEqual(@as(u32, 50_000), segment.reader.doc_count);
            try std.testing.expectEqual(@as(usize, 50_000), try persistentSearchHitCount(alloc, snapshot, "common"));
            var reads = segment_mod.TypedReadScope.init(alloc);
            defer reads.deinit();
            const values = (try reads.get(segment.reader.encoded(), "rank")).?;
            for ([_]u32{ 0, 1, 127, 128, 2048, 49_999 }) |doc| {
                try std.testing.expectEqual(@as(u64, doc), (try values.getU64(doc)).?);
                var key: [32]u8 = undefined;
                try std.testing.expectEqualStrings(try std.fmt.bufPrint(&key, "doc-{d:0>5}", .{doc}), (try segment.reader.storedDoc(doc)).?.id);
            }
            var text = (try segment.reader.invertedIndexScoped(alloc, "body")).?;
            defer text.deinit();
            var result = (try text.lookup("common")).?;
            var postings = try result.iterator(alloc);
            defer postings.deinit();
            for ([_]u32{ 0, 128, 2048, 49_999 }) |doc| {
                const hit = (try postings.advanceToWithPositions(doc)).?;
                try std.testing.expectEqual(doc, hit.doc_id);
                try std.testing.expectEqualSlices(u32, &.{ 0, 2, 5 }, hit.positions);
            }
        }
    };
    for (0..2) |parity| {
        const bytes = try Harness.build(a, @intCast(parity));
        defer a.free(bytes);
        try index.indexSegment(bytes);
    }
    const pinned = index.acquireSnapshot();
    defer pinned.release();
    const ids = [_]u64{ pinned.segments[0].id, pinned.segments[1].id };
    const clock = @import("antfly_platform").time;
    const started = clock.monotonicNs();
    const prepared = try index.prepareMergedSegmentToFile(pinned, &.{ 0, 1 });
    const elapsed = clock.monotonicNs() - started;
    try std.testing.expect(try index.replaceSegmentsIfActiveManyPrepared(&ids, prepared));
    try Harness.verify(a, index.snapshot());
    try index.syncMain(true);
    index.close();
    open = false;
    index = try PersistentIndex.open(a, options);
    open = true;
    try Harness.verify(a, index.snapshot());
    try std.testing.expectEqual(@as(usize, 50_000), try persistentSearchHitCount(a, pinned, "common"));
    std.debug.print("LITE_NATIVE_SORTED_MERGE documents=50000 elapsed_ns={d} reopen=ok pinned_snapshot=ok\n", .{elapsed});
}

test "lite persistent mapped initial streamed typed flush aborts and reopens atomically" {
    if (builtin.os.tag != .linux and builtin.os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    const introducer = @import("../introducer.zig");
    const analysis = @import("../search/analysis.zig");
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/initial-stream.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    const opts = PersistentIndexOptions{ .path = "/lite-text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true };
    var index = try PersistentIndex.open(a, opts);
    var open = true;
    defer if (open) index.close();
    const Builder = struct {
        allocator: Allocator,
        fail: bool = false,
        fn build(ptr: *anyopaque, output: *segment_mod.SegmentSink) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const FailureSink = struct {
                inner: *segment_mod.SegmentSink,
                fn owner(p: *anyopaque) *@This() {
                    return @ptrCast(@alignCast(p));
                }
                fn len(p: *anyopaque) usize {
                    return owner(p).inner.len();
                }
                fn append(p: *anyopaque, bytes: []const u8) !void {
                    if (owner(p).inner.len() > 100) return error.InjectedStreamWriteFailure;
                    try owner(p).inner.appendSlice(bytes);
                }
                fn byte(p: *anyopaque, value: u8) !void {
                    try append(p, &.{value});
                }
                fn repeat(p: *anyopaque, value: u8, count: usize) !void {
                    try owner(p).inner.appendNTimes(value, count);
                }
                fn patch(p: *anyopaque, offset: usize, bytes: []const u8) !void {
                    try owner(p).inner.writeAt(offset, bytes);
                }
                fn prefix(p: *anyopaque, count: usize) !u32 {
                    return owner(p).inner.crc32Prefix(count);
                }
                fn range(p: *anyopaque, offset: usize, count: usize) !u32 {
                    return owner(p).inner.crc32Range(offset, count);
                }
                const vtable = segment_mod.SegmentSink.VTable{ .len = len, .append_slice = append, .append_byte = byte, .append_ntimes = repeat, .write_at = patch, .crc32_prefix = prefix, .crc32_range = range };
            };
            var failing = FailureSink{ .inner = output };
            var failing_sink = segment_mod.SegmentSink{ .ptr = &failing, .vtable = &FailureSink.vtable };
            try introducer.writeSegmentFromTextWithAnalysisOptions(self.allocator, &.{
                .{ .id = "b", .stored_data = "body b", .text_fields = &.{}, .typed_fields = &.{
                    .{ .field_name = "rank", .value_type = .u64_val, .value = .{ .u64_val = 2 } },
                    .{ .field_name = "label", .value_type = .bytes_val, .value = .{ .bytes_val = "second" } },
                } },
                .{ .id = "a", .stored_data = "body a", .text_fields = &.{}, .typed_fields = &.{
                    .{ .field_name = "rank", .value_type = .u64_val, .value = .{ .u64_val = 1 } },
                } },
            }, &analysis.default_analyzer, .{}, .{ .index_sort = &.{.{ .field = "rank", .desc = false }} }, if (self.fail) &failing_sink else output);
        }
    };
    var builder = Builder{ .allocator = a, .fail = true };
    try std.testing.expectError(error.InjectedStreamWriteFailure, index.indexSegmentFromSinkBuilder(&builder, Builder.build));
    try std.testing.expectEqual(@as(u32, 0), index.snapshot().liveDocCount());
    builder.fail = false;
    _ = try index.indexSegmentFromSinkBuilder(&builder, Builder.build);
    try std.testing.expectEqual(@as(u32, 2), index.snapshot().liveDocCount());
    try std.testing.expect(index.snapshot().segments[0].data == .native);
    try index.syncMain(true);
    index.close();
    open = false;
    index = try PersistentIndex.open(a, opts);
    open = true;
    const reader = index.snapshot().segments[0].reader.encoded();
    try std.testing.expectEqual(@as(u32, 2), reader.doc_count);
    var cursor = segment_mod.SegmentReader.StoredDocCursor.init(a);
    defer cursor.deinit();
    const first = (try cursor.get(reader, 0)).?;
    try std.testing.expectEqualStrings("a", first.id);
    try std.testing.expectEqualStrings("body a", first.data);
    var rank = (try reader.typedDocValuesScoped(a, "rank")).?;
    defer rank.deinit();
    try std.testing.expectEqual(@as(?u64, 1), try rank.getU64(0));
    try std.testing.expectEqual(@as(?u64, 2), try rank.getU64(1));
    var labels = (try reader.typedDocValuesScoped(a, "label")).?;
    defer labels.deinit();
    try std.testing.expect((try labels.getBytesAlloc(0)) == null);
    const label = (try labels.getBytesAlloc(1)).?;
    defer a.free(label);
    try std.testing.expectEqualStrings("second", label);
}

test "lite segment directory open preserves checkpoint and durable files" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/segment-open.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    var storage = lite_indexes.Store.init(a, &docs);
    const before = docs.file.activeCheckpoint();
    var files = try SegmentFileStore.open(a, "/lite-text/segments", storage.storage(), true, .threaded, null);
    defer files.close();
    try std.testing.expectEqualDeep(before, docs.file.activeCheckpoint());
    var published = try files.publish(1, "immutable segment payload");
    published.deinit(a);
    const after = docs.file.activeCheckpoint();
    try std.testing.expect(after.commit_sequence > before.commit_sequence);
    var reopened = try SegmentFileStore.open(a, "/lite-text/segments", storage.storage(), true, .threaded, null);
    defer reopened.close();
    try std.testing.expectEqualDeep(after, docs.file.activeCheckpoint());
    const name = try reopened.pathAlloc(1);
    defer a.free(name);
    const data = try reopened.storage.readFileAlloc(a, name, 1024);
    defer a.free(data);
    try std.testing.expectEqualStrings("immutable segment payload", data);
}

test "empty lite persistent reopen preserves checkpoint" {
    if (builtin.os.tag == .freestanding or builtin.os.tag == .windows or builtin.os.tag == .wasi) return error.SkipZigTest;
    const a = std.testing.allocator;
    const lite_docs = @import("lite/docstore.zig");
    const lite_indexes = @import("lite/index_storage.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/persistent-open.aflite", .{tmp.sub_path});
    defer a.free(path);
    var docs = try lite_docs.Store.createWithOptions(a, path, .{ .no_sync = true, .io = std.testing.io, .reclamation = .{ .enabled = false } });
    defer docs.close();
    // Isolate index recovery from independent background page reclamation.
    docs.maintenance_start_suppressed = true;
    var storage = lite_indexes.Store.init(a, &docs);
    const opts = PersistentIndexOptions{ .path = "/lite-text", .io = std.testing.io, .main_lsm_storage = storage.storage(), .wal_storage = storage.storage(), .main_no_sync = true, .wal_no_sync = true };
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
    }
    const before = docs.file.activeCheckpoint();
    var reopened = try PersistentIndex.open(a, opts);
    defer reopened.close();
    try std.testing.expectEqualDeep(before, docs.file.activeCheckpoint());
    try std.testing.expectEqual(@as(u32, 0), reopened.snapshot().liveDocCount());
}

// Another process's publications, rewrites and merges reach this process's
// snapshot through `refreshFromTip`, without reopening the index.
test "persistent index refreshes another writer's segments, rewrites and merges from the tip" {
    const alloc = std.testing.allocator;
    var test_sink = InlinePublicationTestSink{ .allocator = alloc };
    defer test_sink.deinit(alloc);
    var writer_buf: [256]u8 = undefined;
    const writer_path = persistTmpPath(&writer_buf);
    defer cleanupPersistDir(writer_path);
    var reader_buf: [256]u8 = undefined;
    const reader_path = persistTmpPath(&reader_buf);
    defer cleanupPersistDir(reader_path);
    var writer = try openVersionedTestIndex(alloc, &test_sink, writer_path);
    defer writer.close();
    var reader = try openVersionedTestIndex(alloc, &test_sink, reader_path);
    defer reader.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try writer.indexSegment(first);
    try reader.refreshFromTip();
    {
        const snap = reader.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
    }

    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try writer.indexSegment(second);
    const current = (try test_sink.docVersion("doc:a")).?;
    try reader.refreshFromTip();
    var ids = std.ArrayListUnmanaged(u64).empty;
    defer ids.deinit(alloc);
    {
        const snap = reader.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 2), snap.segments.len);
        // The rewrite made the first copy dead.
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
        for (snap.segments) |segment| try ids.append(alloc, segment.id);
    }

    const merged = try alloc.alloc([]u8, 1);
    merged[0] = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:a", .term = "beta", .version = current }});
    try std.testing.expect(try writer.replaceSegmentsIfActiveManyOwnedWithDeletes(ids.items, merged, null));
    try reader.refreshFromTip();
    const snap = reader.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
    try std.testing.expect(std.mem.indexOfScalar(u64, ids.items, snap.segments[0].id) == null);
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
}

// A merge planned from a view a peer has since merged past is stale: its
// input removal is refused, and the refresh it triggers
// (`IndexManager.removeMergeInputs`, then `refreshFromTip`) leaves the next
// plan the peer's output as its only input, never the retired inputs.
// A refresh is read and planned without the index's locks, then installed
// only if nothing reached the index meanwhile: a publication after the
// preparation makes it stale, and a fresh preparation installs.
test "persistent index installs a prepared tip refresh only while nothing moved" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var index = try openVersionedTestIndex(alloc, &sink, path);
    defer index.close();
    var peer_path_buf: [256]u8 = undefined;
    const peer_path = try std.fmt.bufPrintSentinel(&peer_path_buf, "{s}-peer", .{path}, 0);
    defer cleanupPersistDir(peer_path.ptr);
    var peer = try openVersionedTestIndex(alloc, &sink, peer_path);
    defer peer.close();

    const peer_segment = try buildSimpleSegment(alloc, "doc:peer", "peer");
    defer alloc.free(peer_segment);
    try peer.indexSegment(peer_segment);

    var stale = try index.prepareRefreshFromTip();
    defer stale.deinit(alloc);
    // This index publishes after the preparation read the tip.
    const own_segment = try buildSimpleSegment(alloc, "doc:own", "own");
    defer alloc.free(own_segment);
    try index.indexSegment(own_segment);
    try std.testing.expect(!try index.installPreparedRefreshFromTip(&stale));

    var fresh = try index.prepareRefreshFromTip();
    defer fresh.deinit(alloc);
    try std.testing.expect(try index.installPreparedRefreshFromTip(&fresh));
    const snapshot = index.writer.acquireSnapshot();
    defer snapshot.release();
    try std.testing.expectEqual(@as(usize, 2), snapshot.segments.len);
}

// A refresh reads only the records other writers changed since the mirror
// last synced: no full load, and work sized by the change. A publication
// after the read makes it stale; history reclaimed past the sync point
// leaves only the refresh from the tip.
test "persistent index refreshes from changed records and falls back to the tip" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var own_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 1 };
    var peer_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 2 };
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var peer_path_buf: [256]u8 = undefined;
    const peer_path = try std.fmt.bufPrintSentinel(&peer_path_buf, "{s}-peer", .{path}, 0);
    defer cleanupPersistDir(peer_path.ptr);
    var index = try PersistentIndex.open(alloc, .{ .path = path, .main_backend = .native_catalog, .main_native_catalog_sink = own_feed.catalogSink() });
    defer index.close();
    var peer = try PersistentIndex.open(alloc, .{ .path = peer_path, .main_backend = .native_catalog, .main_native_catalog_sink = peer_feed.catalogSink() });
    defer peer.close();
    try std.testing.expect(index.versioned and peer.versioned);

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try peer.indexSegment(first);
    const loads = sink.full_loads;
    {
        var changes = (try index.prepareRefreshFromChanges()).?;
        defer changes.deinit(alloc);
        try std.testing.expect(changes.changes.mutations.len != 0);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    }
    {
        const snap = index.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 1), snap.segments.len);
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
    }

    // A rewrite: the first copy becomes dead.
    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try peer.indexSegment(second);
    {
        var changes = (try index.prepareRefreshFromChanges()).?;
        defer changes.deinit(alloc);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    }
    {
        const snap = index.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 2), snap.segments.len);
        try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
    }
    // Nothing changed since: an empty refresh.
    {
        var changes = (try index.prepareRefreshFromChanges()).?;
        defer changes.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 0), changes.changes.mutations.len);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    }
    try std.testing.expectEqual(loads, sink.full_loads);

    const third = try buildSimpleSegment(alloc, "doc:b", "gamma");
    defer alloc.free(third);
    try peer.indexSegment(third);
    {
        var stale = (try index.prepareRefreshFromChanges()).?;
        defer stale.deinit(alloc);
        const own = try buildSimpleSegment(alloc, "doc:own", "own");
        defer alloc.free(own);
        try index.indexSegment(own);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.stale, try index.installRefreshFromChanges(&stale));
    }
    // The history the mirror needs is gone: only the tip can refresh it.
    sink.reclaimed_through = sink.sequence;
    try std.testing.expect((try index.prepareRefreshFromChanges()) == null);
    {
        var prepared = try index.prepareRefreshFromTip();
        defer prepared.deinit(alloc);
        try std.testing.expect(try index.installPreparedRefreshFromTip(&prepared));
    }
    {
        const snap = index.writer.acquireSnapshot();
        defer snap.release();
        try std.testing.expectEqual(@as(usize, 4), snap.segments.len);
        try std.testing.expectEqual(@as(u32, 3), snap.liveDocCount());
    }
    // The full load synced the mirror: later changes refresh by record.
    const fourth = try buildSimpleSegment(alloc, "doc:c", "delta");
    defer alloc.free(fourth);
    try peer.indexSegment(fourth);
    var changes = (try index.prepareRefreshFromChanges()).?;
    defer changes.deinit(alloc);
    // The records of one publication, not the index's.
    try std.testing.expect(changes.changes.mutations.len != 0 and changes.changes.mutations.len < sink.entries.items.len);
    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    const snap = index.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 5), snap.segments.len);
    try std.testing.expectEqual(@as(u32, 4), snap.liveDocCount());
}

// The change refresh's heavy work (reading the new segment, building the
// replacement and its statistics, locating newly dead versions in kept
// segments) is done before any lock of the index: it finishes with the
// index's storage and writer locks held elsewhere, and the install that
// follows takes them only to validate and swap.
test "persistent index prepares a change refresh without its locks" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var own_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 1 };
    var peer_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 2 };
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var peer_path_buf: [256]u8 = undefined;
    const peer_path = try std.fmt.bufPrintSentinel(&peer_path_buf, "{s}-peer", .{path}, 0);
    defer cleanupPersistDir(peer_path.ptr);
    var index = try PersistentIndex.open(alloc, .{ .path = path, .main_backend = .native_catalog, .main_native_catalog_sink = own_feed.catalogSink() });
    defer index.close();
    var peer = try PersistentIndex.open(alloc, .{ .path = peer_path, .main_backend = .native_catalog, .main_native_catalog_sink = peer_feed.catalogSink() });
    defer peer.close();

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try peer.indexSegment(first);
    {
        var changes = (try index.prepareRefreshFromChanges()).?;
        defer changes.deinit(alloc);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    }
    // A rewrite: a new segment, and the first copy, in a kept segment whose
    // versions this index has not indexed, dies.
    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try peer.indexSegment(second);
    try std.testing.expectEqual(@as(usize, 0), index.version_locations.segments.count());

    const Prepare = struct {
        index: *PersistentIndex,
        result: ?anyerror!?PersistentIndex.PreparedChangeRefresh = null,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.result = self.index.prepareRefreshFromChanges();
            self.done.store(true, .release);
        }
    };
    var prepare: Prepare = .{ .index = &index };
    index.lockStorage();
    index.writer.lockMutex();
    var held = true;
    defer if (held) {
        index.writer.mu.unlock();
        index.unlockStorage();
    };
    const thread = try std.Thread.spawn(.{}, Prepare.run, .{&prepare});
    var waited_ms: usize = 0;
    while (!prepare.done.load(.acquire) and waited_ms < 30_000) : (waited_ms += 5) std.Io.sleep(std.testing.io, .fromMilliseconds(5), .awake) catch {};
    const finished = prepare.done.load(.acquire);
    index.writer.mu.unlock();
    index.unlockStorage();
    held = false;
    thread.join();
    try std.testing.expect(finished);

    var changes = (try prepare.result.?).?;
    defer changes.deinit(alloc);
    const delta = &changes.delta.?;
    try std.testing.expect(delta.replacement != null);
    // The kept segment's deletions and the mirror are built too, and the
    // column decoded to find the dead version is still private.
    try std.testing.expectEqual(@as(usize, 1), delta.kept.items.len);
    try std.testing.expect(delta.mirror != null);
    try std.testing.expectEqual(@as(usize, 1), delta.columns.items.len);
    try std.testing.expectEqual(@as(usize, 0), index.version_locations.segments.count());
    // A reader of the snapshot before the delta keeps its own tombstones:
    // the delta publishes the kept segment's new ones with the new segment.
    const before = index.writer.acquireSnapshot();
    defer before.release();
    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try index.installRefreshFromChanges(&changes));
    try std.testing.expectEqual(@as(u32, 1), before.liveDocCount());
    try std.testing.expectEqual(@as(usize, 1), before.segments.len);
    const snap = index.writer.acquireSnapshot();
    defer snap.release();
    try std.testing.expectEqual(@as(usize, 2), snap.segments.len);
    try std.testing.expectEqual(@as(u32, 1), snap.liveDocCount());
}

fn openFeedTestPair(alloc: Allocator, sink: *InlinePublicationTestSink, own_feed: *InlinePublicationTestSink.Feed, peer_feed: *InlinePublicationTestSink.Feed, path: anytype, peer_path: anytype) !struct { PersistentIndex, PersistentIndex } {
    _ = sink;
    var index = try PersistentIndex.open(alloc, .{ .path = path, .main_backend = .native_catalog, .main_native_catalog_sink = own_feed.catalogSink() });
    errdefer index.close();
    const peer = try PersistentIndex.open(alloc, .{ .path = peer_path, .main_backend = .native_catalog, .main_native_catalog_sink = peer_feed.catalogSink() });
    return .{ index, peer };
}

fn refreshFromChangesForTest(index: *PersistentIndex) !PersistentIndex.ChangeRefreshOutcome {
    var changes = (try index.prepareRefreshFromChanges()).?;
    defer changes.deinit(index.alloc);
    return try index.installRefreshFromChanges(&changes);
}

// An inline write staged after a change refresh was prepared may still be
// waiting to install when the refresh would publish: the refresh neither
// publishes nor clears the decision stamps that write depends on, and its
// cut stays uncovered until the write lands.
// The version lookup keeps one route per version, so a death costs one probe
// whatever the number of segments. A segment attached by a refresh is routed
// in bounded steps, answering through its own index until then, and a
// detached one leaves the routes the same way: no lock holder does more than
// one step.
fn versionLocationsTestSegment(alloc: Allocator, seg_id: u64, first: u64, count: usize) !*PersistentIndex.VersionLocations.SegmentVersions {
    const column = try alloc.alloc(u64, count);
    const index = alloc.create(PersistentIndex.VersionLocations.SegmentVersions) catch |err| {
        alloc.free(column);
        return err;
    };
    index.* = .{ .seg_id = seg_id, .column = column };
    errdefer index.destroy(alloc);
    for (index.column, 0..) |*version, i| version.* = first + i;
    try index.by_version.ensureTotalCapacity(alloc, @intCast(count));
    for (index.column, 0..) |version, i| index.by_version.putAssumeCapacity(version, @intCast(i));
    return index;
}

fn attachVersionLocationsTestSegment(alloc: Allocator, locations: *PersistentIndex.VersionLocations, seg_id: u64, first: u64, count: usize) !void {
    const index = try versionLocationsTestSegment(alloc, seg_id, first, count);
    locations.attachLocked(alloc, index) catch |err| {
        index.destroy(alloc);
        return err;
    };
}

test "persistent index version routes move in bounded steps" {
    const alloc = std.testing.allocator;
    const VersionLocations = PersistentIndex.VersionLocations;
    const budget = VersionLocations.step_budget;
    var locations: VersionLocations = .{};
    defer locations.deinit(alloc);
    const count = 10_000;
    try attachVersionLocationsTestSegment(alloc, &locations, 7, 1000, count);

    // No lock holder allocates a route table: routing waits for one, and
    // the pending segment answers through its own index meanwhile.
    locations.advanceLocked(alloc);
    try std.testing.expectEqual(@as(u32, 0), locations.route.live.capacity());
    try std.testing.expect(locations.route.wanted != 0);
    try std.testing.expect(locations.route.get(1000) == null);
    try std.testing.expectEqual(@as(u32, count - 1), locations.segments.get(7).?.by_version.get(1000 + count - 1).?);
    try locations.grow(alloc, locations.route.wanted);
    try std.testing.expectEqual(@as(usize, 0), locations.route.wanted);
    const capacity = locations.route.live.capacity();
    locations.advanceLocked(alloc);
    try std.testing.expectEqual(@as(u32, budget), locations.route.live.count());
    try std.testing.expectEqual(@as(u32, 0), locations.route.get(1000).?.local_id);
    try std.testing.expect(locations.route.get(1000 + count - 1) == null);
    while (locations.pending.first != null) locations.advanceLocked(alloc);
    try std.testing.expectEqual(capacity, locations.route.live.capacity());
    try std.testing.expectEqual(@as(u32, count), locations.route.live.count());
    try std.testing.expectEqual(@as(usize, 0), locations.segments.get(7).?.by_version.count());

    // A replacement table: routed segments move into it in bounded steps
    // while the table it replaced answers for them.
    var table: VersionLocations.RouteMap.Map = .empty;
    defer table.deinit(alloc);
    try table.ensureTotalCapacity(alloc, 4 * count);
    locations.swapTableLocked(&table);
    try std.testing.expectEqual(@as(u32, 0), locations.route.live.count());
    try std.testing.expectEqual(@as(u32, count - 1), locations.route.get(1000 + count - 1).?.local_id);
    locations.advanceLocked(alloc);
    try std.testing.expectEqual(@as(u32, budget), locations.route.live.count());
    while (locations.rerouting.first != null) locations.advanceLocked(alloc);
    try std.testing.expectEqual(@as(u32, 0), locations.route.old.capacity());
    try std.testing.expectEqual(@as(u32, count), locations.route.live.count());
    try std.testing.expectEqual(@as(u32, 0), locations.route.get(1000).?.local_id);

    // A swap retags no segment: a partly routed pending one restarts, and a
    // rerouting one detached mid-way leaves the old generation's list.
    {
        try attachVersionLocationsTestSegment(alloc, &locations, 21, 600_000, 10);
        try attachVersionLocationsTestSegment(alloc, &locations, 20, 500_000, count);
        while (locations.segments.get(21).?.queue == .pending) locations.advanceLocked(alloc);
        const partial = locations.segments.get(20).?;
        try std.testing.expect(partial.queue == .pending and partial.cursor != 0);
        var second: VersionLocations.RouteMap.Map = .empty;
        defer second.deinit(alloc);
        try second.ensureTotalCapacity(alloc, 8 * count);
        const generation = locations.route.generation;
        locations.swapTableLocked(&second);
        try std.testing.expectEqual(generation +% 1, locations.route.generation);
        try std.testing.expect(partial.cursor != 0 and partial.table == generation);
        try std.testing.expectEqual(@as(u64, 21), VersionLocations.SegmentVersions.of(locations.rerouting.last.?).seg_id);
        locations.detachLocked(alloc, 21);
        try std.testing.expect(locations.rerouting.last == null or VersionLocations.SegmentVersions.of(locations.rerouting.last.?).seg_id != 21);
        locations.settle(alloc);
        try std.testing.expectEqual(locations.route.generation, partial.table);
        try std.testing.expectEqual(@as(u32, count - 1), locations.route.get(500_000 + count - 1).?.local_id);
        try std.testing.expect(locations.route.get(600_000) == null);
        try std.testing.expectEqual(@as(u32, 0), locations.route.get(1000).?.local_id);
        locations.detachLocked(alloc, 20);
        locations.settle(alloc);
    }

    // Retirement keeps half of every step however much routing is queued.
    try attachVersionLocationsTestSegment(alloc, &locations, 8, 100_000, count);
    locations.detachLocked(alloc, 7);
    try std.testing.expect(!locations.segments.contains(7));
    locations.advanceLocked(alloc);
    try std.testing.expectEqual(@as(usize, budget / 2), VersionLocations.SegmentVersions.of(locations.retiring.first.?).cursor);
    try std.testing.expectEqual(@as(usize, budget / 2), VersionLocations.SegmentVersions.of(locations.pending.first.?).cursor);

    // Detaching from the middle of a queue is O(1).
    try attachVersionLocationsTestSegment(alloc, &locations, 9, 200_000, 10);
    try attachVersionLocationsTestSegment(alloc, &locations, 10, 300_000, 10);
    try attachVersionLocationsTestSegment(alloc, &locations, 11, 400_000, 10);
    locations.detachLocked(alloc, 10);
    try std.testing.expectEqual(@as(usize, 3), locations.pending.len());
    try std.testing.expectEqual(@as(usize, 2), locations.retiring.len());
    locations.settle(alloc);
    try std.testing.expectEqual(@as(usize, 0), locations.pending.len());
    try std.testing.expectEqual(@as(usize, 0), locations.retiring.len());
    try std.testing.expectEqual(@as(u32, count + 20), locations.route.live.count());
    try std.testing.expect(locations.route.get(1000) == null);
    try std.testing.expect(locations.route.get(300_000) == null);
    try std.testing.expectEqual(@as(u64, 11), locations.route.get(400_009).?.seg_id);
}

test "persistent index version routes rebuild a table full of tombstones" {
    const alloc = std.testing.allocator;
    var locations: PersistentIndex.VersionLocations = .{};
    defer locations.deinit(alloc);
    const count = 5_000;
    var rebuilt = false;
    for (0..12) |round| {
        const seg_id: u64 = 100 + round;
        try attachVersionLocationsTestSegment(alloc, &locations, seg_id, (round + 1) * 1_000_000, count);
        locations.settle(alloc);
        try std.testing.expectEqual(@as(u32, count), locations.route.live.count());
        const before = locations.route.live_removed;
        locations.detachLocked(alloc, seg_id);
        locations.settle(alloc);
        if (locations.route.live_removed < before + count) rebuilt = true;
        // Churn never grows the table: misses stay short.
        try std.testing.expect(locations.route.live_removed <= locations.route.live.capacity() / 2);
        try std.testing.expect(locations.route.live.capacity() <= 8 * count);
    }
    try std.testing.expect(rebuilt);
}

fn buildVersionLocationsScenario(alloc: Allocator, segment: *const index_mod.SegmentEntry) !void {
    const index = try PersistentIndex.VersionLocations.SegmentVersions.build(alloc, segment, true);
    index.destroy(alloc);
}

test "persistent index version column decode survives every allocation failure" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var index = try PersistentIndex.open(alloc, .{ .path = path });
    defer index.close();
    const bytes = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(bytes);
    try index.indexSegment(bytes);
    const snap = index.writer.acquireSnapshot();
    defer snap.release();
    // The segment carries a version column, so every allocation is reached.
    const column = (try snap.segments[0].reader.docVersionsAlloc(alloc)).?;
    defer alloc.free(column);
    try std.testing.expectEqual(@as(usize, 1), column.len);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, buildVersionLocationsScenario, .{&snap.segments[0]});
}

test "persistent index change refresh yields to an inline write staged after preparation" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var own_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 1 };
    var peer_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 2 };
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var peer_path_buf: [256]u8 = undefined;
    const peer_path = try std.fmt.bufPrintSentinel(&peer_path_buf, "{s}-peer", .{path}, 0);
    defer cleanupPersistDir(peer_path.ptr);
    var index, var peer = try openFeedTestPair(alloc, &sink, &own_feed, &peer_feed, path, peer_path);
    defer index.close();
    defer peer.close();
    const backend = index.main_store_owner.native_catalog;

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try peer.indexSegment(first);
    const synced = backend.synced_through.load(.acquire);
    {
        var changes = (try index.prepareRefreshFromChanges()).?;
        defer changes.deinit(alloc);
        // Staged under the apply guard and released before installing.
        _ = index.inline_segments_pending.fetchAdd(1, .acq_rel);
        defer _ = index.inline_segments_pending.fetchSub(1, .acq_rel);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.stale, try index.installRefreshFromChanges(&changes));
        try std.testing.expectEqual(synced, backend.synced_through.load(.acquire));
        try std.testing.expectEqual(@as(usize, 0), index.writer.snapshot().segments.len);
    }
    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try refreshFromChangesForTest(&index));
    try std.testing.expect(backend.synced_through.load(.acquire) > synced);
}

// The shared version lookup changes only with a published delta: a stale
// preparation leaves it as it was, a published one takes the columns it
// decoded, and a later delta that retires those segments drops them.
test "persistent index change refresh keeps decoded version columns private until it publishes" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var own_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 1 };
    var peer_feed: InlinePublicationTestSink.Feed = .{ .sink = &sink, .origin = 2 };
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var peer_path_buf: [256]u8 = undefined;
    const peer_path = try std.fmt.bufPrintSentinel(&peer_path_buf, "{s}-peer", .{path}, 0);
    defer cleanupPersistDir(peer_path.ptr);
    var index, var peer = try openFeedTestPair(alloc, &sink, &own_feed, &peer_feed, path, peer_path);
    defer index.close();
    defer peer.close();
    const locations = &index.version_locations;

    const first = try buildSimpleSegment(alloc, "doc:a", "alpha");
    defer alloc.free(first);
    try peer.indexSegment(first);
    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try refreshFromChangesForTest(&index));
    const kept_id = index.writer.snapshot().segments[0].id;

    // A rewrite kills the copy in the kept, unindexed segment.
    const second = try buildSimpleSegment(alloc, "doc:a", "beta");
    defer alloc.free(second);
    try peer.indexSegment(second);
    {
        var stale = (try index.prepareRefreshFromChanges()).?;
        defer stale.deinit(alloc);
        try std.testing.expectEqual(@as(usize, 1), stale.delta.?.columns.items.len);
        const own = try buildSimpleSegment(alloc, "doc:own", "own");
        defer alloc.free(own);
        try index.indexSegment(own);
        try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.stale, try index.installRefreshFromChanges(&stale));
    }
    try std.testing.expect(!locations.segments.contains(kept_id));

    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try refreshFromChangesForTest(&index));
    try std.testing.expect(locations.segments.contains(kept_id));
    try std.testing.expectEqual(@as(u32, 2), index.writer.snapshot().liveDocCount());

    // The peer merges everything into one segment: the kept segment
    // retires, and its column leaves the lookup.
    var ids = std.ArrayListUnmanaged(u64).empty;
    defer ids.deinit(alloc);
    for (peer.writer.snapshot().segments) |segment| try ids.append(alloc, segment.id);
    const current = (try sink.docVersion("doc:a")).?;
    const merged = try alloc.alloc([]u8, 1);
    merged[0] = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:a", .term = "beta", .version = current }});
    try std.testing.expect(try peer.replaceSegmentsIfActiveManyOwnedWithDeletes(ids.items, merged, null));
    try std.testing.expectEqual(PersistentIndex.ChangeRefreshOutcome.installed, try refreshFromChangesForTest(&index));
    try std.testing.expect(!locations.segments.contains(kept_id));
}

test "persistent index refreshed after a peer merge plans from the peer's output" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var index = try openVersionedTestIndex(alloc, &sink, path);
    defer index.close();

    const older = try DocVersion.of(1, 0);
    const newer = try DocVersion.of(2, 0);
    const old_key = l0Key(l0SegmentId(older));
    const new_key = l0Key(l0SegmentId(newer));
    const first = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:a", .term = "alpha", .version = older }});
    defer alloc.free(first);
    const second = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:b", .term = "beta", .version = newer }});
    defer alloc.free(second);
    try sink.foreignPut(l0_namespace, &old_key, first);
    try sink.foreignPut(l0_namespace, &new_key, second);
    try index.refreshChangedFromTip(&.{
        .{ .namespace = l0_namespace, .key = &old_key },
        .{ .namespace = l0_namespace, .key = &new_key },
    });
    const inputs = [_]u64{ l0SegmentId(older), l0SegmentId(newer) };
    {
        const snapshot = index.writer.acquireSnapshot();
        defer snapshot.release();
        try std.testing.expectEqual(@as(usize, 2), snapshot.segments.len);
    }

    // The peer merges both records into one segment.
    const merged_id: u64 = 1;
    const merged_key = std.mem.toBytes(std.mem.nativeToBig(u64, merged_id));
    const active_key = activeSegmentMetaKey(merged_id);
    try sink.foreignDelete(l0_namespace, &old_key);
    try sink.foreignDelete(l0_namespace, &new_key);
    try sink.foreignPut("segments", &merged_key, second);
    try sink.foreignPut("meta", &active_key, "");
    try sink.foreignPut("meta", meta_next_seg_id, &PersistentIndex.nextSegmentIdValue(merged_id, 1));

    try index.refreshFromTip();
    try std.testing.expect(!try index.removeSegmentsIfActive(&inputs));
    const snapshot = index.writer.acquireSnapshot();
    defer snapshot.release();
    try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
    try std.testing.expectEqual(merged_id, snapshot.segments[0].id);
    for (snapshot.segments) |segment| for (inputs) |input| try std.testing.expect(segment.id != input);
}

test "persistent index applies peer level-0, merge and rebuild deltas" {
    const alloc = std.testing.allocator;
    var sink = InlinePublicationTestSink{ .allocator = alloc };
    defer sink.deinit(alloc);
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var index = try openVersionedTestIndex(alloc, &sink, path);
    defer index.close();

    // Serving readers must follow the same incremental path.
    index.read_only = true;
    const initial_loads = sink.full_loads;

    const older = try DocVersion.of(1, 0);
    const newer = try DocVersion.of(2, 0);
    const old_key = l0Key(l0SegmentId(older));
    const new_key = l0Key(l0SegmentId(newer));
    const first = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:a", .term = "alpha", .version = older }});
    defer alloc.free(first);
    const second = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:a", .term = "beta", .version = newer }});
    defer alloc.free(second);

    // The pinned cut contains this segment even though the live sink does
    // not. Peer refresh must install the supplied value without rereading it.
    try index.refreshPeerDelta(&.{.{ .namespace = l0_namespace, .key = &old_key, .value = first }});
    {
        const snapshot = index.writer.acquireSnapshot();
        defer snapshot.release();
        try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
        try std.testing.expectEqual(@as(u32, 1), snapshot.liveDocCount());
    }
    try sink.foreignPut(l0_namespace, &old_key, first);
    try sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(older));

    var dead = roaring.RoaringBitmap.init(alloc);
    defer dead.deinit();
    try dead.add(@truncate(older));
    const dead_bytes = try dead.toBytes(alloc);
    defer alloc.free(dead_bytes);
    const dead_key = deadKey(@intCast(older >> 32));
    try sink.foreignPut(dead_namespace, &dead_key, dead_bytes);
    try sink.foreignPut(l0_namespace, &new_key, second);
    try sink.foreignPut(native_catalog_backend.tip_namespace, "doc:a", &DocVersion.encode(newer));
    try index.refreshChangedFromTip(&.{
        .{ .namespace = dead_namespace, .key = &dead_key },
        .{ .namespace = l0_namespace, .key = &new_key },
    });
    {
        const snapshot = index.writer.acquireSnapshot();
        defer snapshot.release();
        try std.testing.expectEqual(@as(usize, 2), snapshot.segments.len);
        try std.testing.expectEqual(@as(u32, 1), snapshot.liveDocCount());
    }

    const merged_id: u64 = 1;
    const merged_key = std.mem.toBytes(std.mem.nativeToBig(u64, merged_id));
    const active_key = activeSegmentMetaKey(merged_id);
    try sink.foreignDelete(l0_namespace, &old_key);
    try sink.foreignDelete(l0_namespace, &new_key);
    try sink.foreignDelete(dead_namespace, &dead_key);
    try sink.foreignPut("segments", &merged_key, second);
    try sink.foreignPut("meta", &active_key, "");
    try sink.foreignPut("meta", meta_next_seg_id, &PersistentIndex.nextSegmentIdValue(merged_id, 1));
    try index.refreshChangedFromTip(&.{
        .{ .namespace = l0_namespace, .key = &old_key },
        .{ .namespace = l0_namespace, .key = &new_key },
        .{ .namespace = dead_namespace, .key = &dead_key },
        .{ .namespace = "deletions", .key = &old_key },
        .{ .namespace = "segments", .key = &merged_key },
        .{ .namespace = "meta", .key = &active_key },
    });
    {
        const snapshot = index.writer.acquireSnapshot();
        defer snapshot.release();
        try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
        try std.testing.expectEqual(merged_id, snapshot.segments[0].id);
        try std.testing.expectEqual(@as(u32, 1), snapshot.liveDocCount());
    }

    try std.testing.expectEqual(initial_loads, sink.full_loads);

    var peer_path_buf: [256]u8 = undefined;
    const peer_path = persistTmpPath(&peer_path_buf);
    defer cleanupPersistDir(peer_path);
    var peer = try openVersionedTestIndex(alloc, &sink, peer_path);
    defer peer.close();
    try peer.resetAllForRebuild();
    const rebuilt_copy = try buildVersionedSegment(alloc, &.{.{ .doc_id = "doc:b", .term = "rebuilt", .version = try DocVersion.of(3, 0) }});
    defer alloc.free(rebuilt_copy);
    try peer.indexSegment(rebuilt_copy);
    const rebuilt = peer.writer.acquireSnapshot();
    defer rebuilt.release();
    try std.testing.expectEqual(@as(usize, 1), rebuilt.segments.len);
    const rebuilt_id = rebuilt.segments[0].id;
    try std.testing.expect(rebuilt_id != merged_id);
    const loads_before_rebuild_delta = sink.full_loads;
    const rebuilt_key = std.mem.toBytes(std.mem.nativeToBig(u64, rebuilt_id));
    const rebuilt_active = activeSegmentMetaKey(rebuilt_id);
    try index.refreshChangedFromTip(&.{
        .{ .namespace = "segments", .key = &merged_key },
        .{ .namespace = "meta", .key = &active_key },
        .{ .namespace = "segments", .key = &rebuilt_key },
        .{ .namespace = "meta", .key = &rebuilt_active },
        .{ .namespace = "meta", .key = meta_text_storage_format },
        .{ .namespace = "meta", .key = meta_next_seg_id },
        .{ .namespace = native_catalog_backend.tip_namespace, .key = "doc:a" },
        .{ .namespace = native_catalog_backend.tip_namespace, .key = "doc:b" },
    });
    try std.testing.expectEqual(loads_before_rebuild_delta, sink.full_loads);
    const snapshot = index.writer.acquireSnapshot();
    defer snapshot.release();
    try std.testing.expectEqual(@as(usize, 1), snapshot.segments.len);
    try std.testing.expectEqual(rebuilt_id, snapshot.segments[0].id);
    try std.testing.expectEqual(@as(u32, 1), snapshot.liveDocCount());
}

test "protected directory text scratch inherits either child LSM without an explicit flag" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var wal = lsm_backend.WalProtection.initForStore(io, &@as([32]u8, @splat(7)), @splat(2));
    defer wal.deinit();
    var ring = @import("../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = "unopened" };
    inline for (.{ "main_lsm_options", "wal_lsm_options" }) |field| {
        var path_buf: [256]u8 = undefined;
        const path = persistTmpPath(&path_buf);
        defer cleanupPersistDir(path);
        var opts = PersistentIndexOptions{ .path = path, .io = io };
        try std.testing.expect(!opts.requiresProtectedScratch());
        @field(opts, field).directory_key = .{ .io = io, .provider = ring.provider(), .owner = "child" };
        try std.testing.expect(opts.requiresProtectedScratch());
        @field(opts, field).directory_key = null;
        @field(opts, field).wal_protection = &wal;
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        try std.testing.expect(index.privateScratchDirectory("fallback") == null);
        const scratch = index.authenticatedScratchDirectory("fallback");
        try std.testing.expectEqualStrings(index.segment_files.?.root_dir, scratch.?);
    }
}

test "protected directory text index publishes searchable ciphertext and checkpoints pinned bytes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var main = lsm_backend.WalProtection.initForDirectory(io, &@as([32]u8, @splat(71)), @splat(42));
    defer main.deinit();
    const opts = PersistentIndexOptions{ .path = path, .io = io, .directory_text = .{ .parent = &main, .index_name = "protected" } };
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, PersistentIndex.open(a, opts));
    main.index_format = .graph;
    var unnamed = opts;
    unnamed.directory_text.?.index_name = "";
    try std.testing.expectError(error.InvalidArgument, PersistentIndex.open(a, unnamed));
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io, std.mem.span(path), .{}));
    const marker = "classifieddirectorytext";
    const seg = try buildSimpleSegment(a, "doc:confidential", marker);
    defer a.free(seg);
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        try index.indexSegment(seg);
        const store = &index.segment_files.?;
        const file = try store.pathAlloc(1);
        defer a.free(file);
        const raw = try store.storage.readFileAlloc(a, file, 65536);
        defer a.free(raw);
        try std.testing.expect(std.mem.indexOf(u8, raw, marker) == null);
        try std.testing.expectEqualSlices(u8, raw, (try protected_text.ciphertext(index.snapshot().segments[0].data.source())).contiguous);
        try std.testing.expectError(error.AuthenticationFailed, protected_text.open(a, store.storage, file, &store.protection.?, 2));
        {
            var published = try store.openPublishedSource(file, 1);
            defer published.deinit(a);
            try std.testing.expectEqualSlices(u8, raw, (try protected_text.ciphertext(published.source())).contiguous);
            try std.testing.expectError(error.AuthenticationFailed, store.openPublishedSource(file, 2));
            try std.testing.expectError(error.LsmProtectionModeMismatch, store.mapFile(file));
        }
        {
            var pins = try index.pinNativeCheckpoints();
            defer pins.deinit();
            const dest = try std.fmt.allocPrint(a, "{s}/captured", .{std.mem.span(path)});
            defer a.free(dest);
            try std.testing.expectEqual(@as(u64, raw.len), try pins.segments.?.materialize(a, io, dest, CancellationToken.none));
            const copied = try std.fmt.allocPrint(a, "{s}/1.seg", .{dest});
            defer a.free(copied);
            const checkpoint = try store.storage.readFileAlloc(a, copied, 65536);
            defer a.free(checkpoint);
            try std.testing.expectEqualSlices(u8, raw, checkpoint);
            // The encrypted bytes can be identical while the pathname refers
            // to a different inode. A pinned hardlink capture must detect it.
            var replacement = try store.storage.beginAtomicWrite(a, file);
            replacement.appendSlice(raw) catch |err| {
                replacement.abort();
                return err;
            };
            try replacement.finish();
            const seal_dir = try std.fmt.allocPrint(a, "{s}/sealed", .{std.mem.span(path)});
            defer a.free(seal_dir);
            try std.testing.expectError(error.SourceFileChanged, pins.segments.?.seal(a, io, seal_dir, CancellationToken.none));
        }
    }
    main.index_format = .primary;
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, PersistentIndex.open(a, opts));
    main.index_format = .graph;
    var retained = blk: {
        var reopened = try PersistentIndex.open(a, opts);
        defer reopened.close();
        const results = try reopened.snapshot().search(a, "body", &.{marker}, 10);
        defer a.free(results.hits);
        try std.testing.expectEqual(@as(u32, 1), results.total_count);
        break :blk try reopened.pinNativeCheckpoints();
    };
    defer retained.deinit();
    // Directory ownership, path resolution and the ciphertext all remain
    // usable after the live text writer and its LSM providers have closed.
    const detached = try std.fmt.allocPrint(a, "{s}/detached", .{std.mem.span(path)});
    defer a.free(detached);
    const segment = &retained.segments.?;
    const bytes = try protected_text.ciphertext(segment.snapshot.segments[0].data.source());
    try std.testing.expectEqual(bytes.len(), try segment.seal(a, io, detached, .none));
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, segment.snapshot, marker));
}

test "protected directory text reclaims only interrupted segment publications after writable recovery" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@as([32]u8, @splat(71)), @splat(42));
    defer parent.deinit();
    parent.index_format = .graph;
    const opts = PersistentIndexOptions{ .path = path, .io = io, .directory_text = .{ .parent = &parent, .index_name = "protected" } };
    const marker = "committedsegment";
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        const seg = try buildSimpleSegment(a, "doc:one", marker);
        defer a.free(seg);
        try index.indexSegment(seg);
    }
    const directory = try std.fs.path.join(a, &.{ std.mem.span(path), "segments" });
    defer a.free(directory);
    const dir = try std.Io.Dir.cwd().openDir(io, directory, .{});
    defer dir.close(io);
    const abandoned = [_][]const u8{ "5.seg.tmp-535", "1.seg.tmp-0" };
    const preserved = [_][]const u8{ "8.seg", "0.seg.tmp-0", "01.seg.tmp-9", "2.seg.tmp-01", "1.seg.tmp-18446744073709551616", "notes.tmp-1", "1.seg.tmp-1.tmp-2" };
    for (abandoned ++ preserved) |name| try dir.writeFile(io, .{ .sub_path = name, .data = "partial" });
    try dir.createDir(io, "7.seg.tmp-1", .default_dir);

    // Even a sibling of an active segment cannot replace a missing file.
    try dir.rename("1.seg", dir, "saved", io);
    try std.testing.expectError(error.FileNotFound, PersistentIndex.open(a, opts));
    try dir.rename("saved", dir, "1.seg", io);
    {
        var observer = opts;
        observer.read_only = true;
        var reader = try PersistentIndex.open(a, observer);
        defer reader.close();
        for (abandoned ++ preserved) |name| try dir.access(io, name, .{});
    }
    var writer = try PersistentIndex.open(a, opts);
    defer writer.close();
    for (abandoned) |name| try std.testing.expectError(error.FileNotFound, dir.access(io, name, .{}));
    for (preserved) |name| try dir.access(io, name, .{});
    try dir.access(io, "7.seg.tmp-1", .{});
    try std.testing.expectEqual(@as(usize, 1), try persistentSearchHitCount(a, writer.snapshot(), marker));
}

test "text merge cancellation interrupts a dictionary of one-hit terms before finalization" {
    const a = std.testing.allocator;
    const Probe = struct {
        seen: usize = 0,
        stop: std.atomic.Value(bool) = .init(false),

        fn begin(raw: *anyopaque, _: []const u8, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.seen += 1;
            self.stop.store(true, .release);
        }

        fn finish(_: *anyopaque, _: u32, _: ?inverted_mod.BlockMaxInfo, _: ?u32) !void {}
    };
    var keys: [512][16]u8 = undefined;
    var docs: [keys.len]TestDoc = undefined;
    for (&docs, &keys, 0..) |*doc, *key, i| {
        const value = try std.fmt.bufPrint(key, "id-{d:0>4}", .{i});
        doc.* = .{ .doc_id = value, .term = value, .version = try DocVersion.of(nextTestWriteSequence(), 0) };
    }
    const bytes = try buildVersionedSegment(a, &docs);
    defer a.free(bytes);
    const other = try buildSimpleSegment(a, "other", "other");
    defer a.free(other);
    var first = try segment_mod.SegmentReader.init(a, bytes);
    defer first.deinit();
    var second = try segment_mod.SegmentReader.init(a, other);
    defer second.deinit();
    var out = segment_mod.MemorySegmentSink.init(a);
    defer out.deinit();
    var sink = out.sink();
    var probe: Probe = .{};
    sink.term_observer = .{ .ptr = &probe, .begin = Probe.begin, .finish = Probe.finish };
    const inputs = [_]segment_mod.MergeInput{ .{ .reader = &first }, .{ .reader = &second } };
    try std.testing.expectError(error.Canceled, segment_mod.writeMergedSegmentToSinkWithOptions(a, &sink, &inputs, .{
        .cancellation = CancellationToken.fromAtomic(&probe.stop),
    }));
    try std.testing.expect(probe.seen > 0 and probe.seen <= 256);
}

test "text merge cancellation aborts an unpublished segment and preserves the source on reopen" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    const opts = PersistentIndexOptions{ .path = path, .io = std.testing.io };
    const Stop = struct {
        polls: usize = 0,

        fn canceled(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            self.polls += 1;
            return self.polls == 2;
        }
    };
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        for ([_][]const u8{ "a", "b" }) |id| {
            const bytes = try buildSimpleSegment(a, id, "retained");
            defer a.free(bytes);
            try index.indexSegment(bytes);
        }
        const snapshot = index.acquireSnapshot();
        defer snapshot.release();
        var stop: Stop = .{};
        try std.testing.expectError(error.Canceled, index.prepareMergedSegmentToFileWithOptions(a, a, snapshot, &.{ 0, 1 }, .{
            .cancellation = .{ .ptr = &stop, .is_cancelled_fn = Stop.canceled },
        }));
        try std.testing.expectEqual(@as(usize, 2), stop.polls);
        try std.testing.expectEqual(@as(usize, 2), try persistentSearchHitCount(a, snapshot, "retained"));
    }
    var reopened = try PersistentIndex.open(a, opts);
    defer reopened.close();
    const original = reopened.acquireSnapshot();
    defer original.release();
    try std.testing.expectEqual(@as(usize, 2), original.segments.len);
    const prepared = try reopened.prepareMergedSegmentToFileWithAllocatorsAndDeletes(a, a, original, &.{ 0, 1 }, null);
    try std.testing.expect(try reopened.replaceSegmentsIfActiveManyPrepared(&.{ original.segments[0].id, original.segments[1].id }, prepared));
    try std.testing.expectEqual(@as(usize, 2), try persistentSearchHitCount(a, reopened.snapshot(), "retained"));
}

test "protected directory text sorted compaction retains encrypted remaps across publication" {
    if (comptime builtin.os.tag == .freestanding) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@as([32]u8, @splat(37)), @splat(8));
    defer parent.deinit();
    parent.index_format = .graph;
    const opts = PersistentIndexOptions{
        .path = path,
        .io = io,
        .directory_text = .{ .parent = &parent, .index_name = "private_sorted" },
    };
    // Cross the ordinary spill threshold without overriding the planner.
    const count = if (@sizeOf(usize) == 8) 32768 else 49152;
    const term = "confidentialposting";
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        for (0..2) |parity| {
            var segment = segment_mod.SegmentWriter.init(a);
            defer segment.deinit();
            var inverted = inverted_mod.InvertedIndexBuilder.init(a, .{});
            defer inverted.deinit();
            for (0..count) |doc| {
                var key: [32]u8 = undefined;
                try segment.addStoredDoc(try std.fmt.bufPrint(&key, "private-{d:0>5}", .{2 * doc + parity}), "{}");
                try inverted.addDocument(@intCast(doc), &.{.{ .term = term, .freq = 1, .norm = 10 }});
            }
            const postings = try inverted.build();
            defer a.free(postings);
            try segment.addSection(try segment.addField("body"), .inverted_text, postings);
            try segment.addIndexSortMetadata(&.{.{ .field = "_id", .desc = false }});
            const bytes = try segment.build();
            defer a.free(bytes);
            try index.indexSegment(bytes);
        }
        const snapshot = index.acquireSnapshot();
        defer snapshot.release();
        var map = try segment_mod.MergeSourceMap.init(a, &.{ count, count });
        defer map.deinit();
        const prepared = try index.prepareMergedSegmentToFileWithSourceMap(a, a, snapshot, &.{ 0, 1 }, null, &map);
        const ids = [_]u64{ snapshot.segments[0].id, snapshot.segments[1].id };
        try std.testing.expect(try index.replaceSegmentsIfActiveManyPrepared(&ids, prepared));
        try std.testing.expect(map.file != null);
        for ([_]u32{ 0, 16383, 16384, count - 1 }) |doc| {
            for (0..2) |parity| try std.testing.expectEqual(2 * doc + parity, (try map.lookupRead(parity, doc)).?.doc);
        }
        const ciphertext = (try protected_text.ciphertext(index.snapshot().segments[0].data.source())).contiguous;
        try std.testing.expect(std.mem.indexOf(u8, ciphertext, term) == null);
        try std.testing.expectEqual(2 * count, try persistentSearchHitCount(a, snapshot, term));
    }
    var reopened = try PersistentIndex.open(a, opts);
    defer reopened.close();
    try std.testing.expectEqual(2 * count, try persistentSearchHitCount(a, reopened.snapshot(), term));
}

test "protected directory text compaction retains its read source after the build arena closes" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var path_buf: [256]u8 = undefined;
    const path = persistTmpPath(&path_buf);
    defer cleanupPersistDir(path);
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@as([32]u8, @splat(17)), @splat(4));
    defer parent.deinit();
    parent.index_format = .graph;
    const opts = PersistentIndexOptions{
        .path = path,
        .io = io,
        .directory_text = .{ .parent = &parent, .index_name = "search_notes" },
    };
    const marker = "mergeclassified";
    const seg_a = try buildSimpleSegment(a, "a", marker);
    defer a.free(seg_a);
    const seg_b = try buildSimpleSegment(a, "b", marker);
    defer a.free(seg_b);
    var merged_id: u64 = undefined;
    {
        var index = try PersistentIndex.open(a, opts);
        defer index.close();
        try std.testing.expect(index.privateScratchDirectory("untrusted") == null);
        try std.testing.expectEqualStrings(index.segment_files.?.root_dir, index.authenticatedScratchDirectory("untrusted").?);
        const scratch = index.mergeScratch().?;
        try std.testing.expectEqualStrings(index.segment_files.?.root_dir, scratch.directory);
        const Builder = struct {
            bytes: []const u8,
            fn write(ptr: *anyopaque, sink: *segment_mod.SegmentSink) !void {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                try sink.appendSlice(self.bytes);
            }
        };
        var builder = Builder{ .bytes = seg_a };
        try std.testing.expectEqual(seg_a.len, try index.indexSegmentFromSinkBuilder(&builder, Builder.write));
        try index.indexSegment(seg_b);
        const snapshot = index.acquireSnapshot();
        defer snapshot.release();
        const prepared = blk: {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var work = std.testing.FailingAllocator.init(arena.allocator(), .{});
            const output = try index.prepareMergedSegmentToFileWithAllocatorsAndDeletes(work.allocator(), a, snapshot, &.{ 0, 1 }, null);
            errdefer index.discardPreparedMergeSegments(output);
            try std.testing.expectEqual(work.allocated_bytes, work.freed_bytes);
            break :blk output;
        };
        merged_id = prepared[0].id;
        try std.testing.expect(try index.replaceSegmentsIfActiveManyPrepared(&.{ snapshot.segments[0].id, snapshot.segments[1].id }, prepared));
        try std.testing.expectEqual(@as(usize, 2), try persistentSearchHitCount(a, index.snapshot(), marker));
    }
    const merged_path = try std.fmt.allocPrint(a, "{s}/segments/{d}.seg", .{ std.mem.span(path), merged_id });
    defer a.free(merged_path);
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, merged_path, a, .limited(1024 * 1024));
    defer a.free(bytes);
    try std.testing.expect(std.mem.indexOf(u8, bytes, marker) == null);

    // Opening a protected active set must preserve its catalog across a lost
    // file. Restoring that one encrypted file makes the exact rows readable.
    try std.Io.Dir.cwd().deleteFile(io, merged_path);
    try std.testing.expectError(error.FileNotFound, PersistentIndex.open(a, opts));
    try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = merged_path, .data = bytes });
    var reopened = try PersistentIndex.open(a, opts);
    defer reopened.close();
    try std.testing.expectEqual(@as(usize, 2), try persistentSearchHitCount(a, reopened.snapshot(), marker));
}
