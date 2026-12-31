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

//! Generic write-ahead log (WAL) over ordered durable storage.
//!
//! A reusable, append-only log with LSN ordering, CRC32 integrity,
//! truncation, and replay iteration. Knows nothing about search — just
//! appends opaque byte entries. Usable for search persistence, Raft
//! consensus log, KV storage, or any ordered-write-ahead pattern.
//!
//! Key encoding: LSN as u64 big-endian for lexicographic ordering.
//! Value format: [data_len: u32 LE][data: ...][CRC32: u32 LE]
//! CRC covers data_len + data bytes.

const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");
const Crc32 = @import("antfly_hash").Crc32;
const builtin = @import("builtin");
const build_options = @import("build_options");
const Allocator = std.mem.Allocator;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const backend_adapter = @import("backend_adapter.zig");
const backend_erased = @import("backend_erased.zig");
const backend_types = @import("backend_types.zig");
const lsm_backend = @import("lsm_backend/mod.zig");
const lsm_storage = @import("lsm_backend/storage_io.zig");
const platform = @import("antfly_platform");
const platform_time = @import("antfly_platform").time;
const storage_sim = @import("sim_runtime.zig");
const sim_fixture = @import("sim_fixture.zig");
const wal_sim_fixture = @import("wal_sim_fixture.zig");
const large_entry_threshold = 4096;
const storage_sim_soak = builtin.is_test and @hasDecl(build_options, "storage_sim_soak") and build_options.storage_sim_soak;
var wal_tmp_nonce: u64 = 0;

fn lsmOpenDebugLogsEnabled() bool {
    return platform.env.getenv("ANTFLY_LSM_OPEN_DEBUG") != null;
}

fn nextWalTmpNonce() u64 {
    return @atomicRmw(u64, &wal_tmp_nonce, .Add, 1, .seq_cst);
}

pub const CommitStats = struct {};
pub const CommitBackend = enum { sync, worker_thread, async_io, adaptive };
pub const StorageBackend = enum {
    lsm,
    lsm_memory,
};

const directory_keys = @import("../common/directory_key_mount.zig");
pub const DirectoryKeyringOptions = struct {
    owner: []const u8,
    keyring_path: []const u8,
    wrapping_key_id: ?[]const u8 = null,
    /// A persisted placement must authenticate its original WAL under the writer lease.
    create_if_missing: bool = true,
};

pub const WalOptions = struct {
    /// Node-local credentials for the physical WAL. The handle copies these at open.
    directory_keyring: ?DirectoryKeyringOptions = null,
    map_size: usize = 64 * 1024 * 1024, // 64MB default
    no_sync: bool = false,
    disable_compression: bool = false,
    artificial_sync_delay_ns: u64 = 0,
    group_commit_window_ns: u64 = 0,
    group_commit_max_requests: usize = 64,
    commit_backend: CommitBackend = .adaptive,
    backend: ?StorageBackend = null,
    read_only: bool = false,
    storage: ?lsm_storage.Storage = null,
    lsm_options: lsm_backend.Options = .{},
    clock: storage_sim.Clock = storage_sim.real_clock,
    commit_scheduler: storage_sim.CompletionScheduler = storage_sim.real_completion_scheduler,
    model_commit_backend_completions: bool = false,

    pub fn resolvedBackend(self: WalOptions) StorageBackend {
        return self.backend orelse .lsm;
    }
};

pub const WalEntry = struct {
    lsn: u64,
    data: []const u8,
};

pub const BatchAppendResult = struct {
    first_lsn: u64,
    count: usize,

    pub fn isEmpty(self: BatchAppendResult) bool {
        return self.count == 0;
    }

    pub fn lsnAt(self: BatchAppendResult, index: usize) u64 {
        std.debug.assert(index < self.count);
        return self.first_lsn + index;
    }

    pub fn lastLsn(self: BatchAppendResult) ?u64 {
        if (self.count == 0) return null;
        return self.first_lsn + self.count - 1;
    }
};

/// Result of an append guarded by a durable idempotency key. The key and
/// digest live in the same transaction and namespace as the WAL entry, so a
/// crash can expose neither half of the publication boundary.
pub const IdempotentAppendResult = struct {
    lsn: u64,
    appended: bool,
};

pub const WalStats = struct {
    append_calls: u64 = 0,
    append_batch_calls: u64 = 0,
    logical_entries: u64 = 0,
    physical_commits: u64 = 0,
    grouped_commits: u64 = 0,
    grouped_requests: u64 = 0,
    max_requests_per_commit: u64 = 0,
    max_entries_per_commit: u64 = 0,
    total_wait_ns: u64 = 0,
    total_coalesce_ns: u64 = 0,
    total_txn_open_ns: u64 = 0,
    total_put_ns: u64 = 0,
    total_commit_ns: u64 = 0,
    inner_segment_syncs: u64 = 0,
    inner_index_syncs: u64 = 0,
    post_commit_segment_syncs: u64 = 0,
    post_commit_index_syncs: u64 = 0,
};

pub const FullStats = struct {
    wal: WalStats,
    commit: ?CommitStats,
};

const CommitBatch = struct {
    head: ?*AppendRequest = null,
    tail: ?*AppendRequest = null,
    request_count: usize = 0,
    entry_count: usize = 0,
};

const CommitRunStats = struct {
    request_count: usize = 0,
    entry_count: usize = 0,
    txn_open_ns: u64 = 0,
    put_ns: u64 = 0,
    commit_ns: u64 = 0,
    inner_segment_syncs: u64 = 0,
    inner_index_syncs: u64 = 0,
    post_commit_segment_syncs: u64 = 0,
    post_commit_index_syncs: u64 = 0,
};

const CommitBatchResult = union(enum) {
    success: BatchAppendResult,
    failure: anyerror,
};

const CommitAttempt = struct {
    result: CommitBatchResult,
    stats: CommitRunStats,
};

const AppendRequest = struct {
    next: ?*AppendRequest = null,
    entries: []const []const u8,
    initial_lsn: ?u64 = null,
    result: BatchAppendResult = .{ .first_lsn = 0, .count = 0 },
    err: ?anyerror = null,
    maybe_applied: bool = false,
    done: bool = false,
};

const DurabilitySyncStats = struct {
    segment_syncs: u64 = 0,
    index_syncs: u64 = 0,
};

const default_namespace: backend_types.Namespace = .{};

const StoreOwner = union(enum) {
    lsm: lsm_backend.BackendHandle,

    fn close(self: *StoreOwner, _: Allocator) void {
        switch (self.*) {
            .lsm => |*handle| handle.close(),
        }
        self.* = undefined;
    }

    fn abandonAfterCrash(self: *StoreOwner, _: Allocator) void {
        switch (self.*) {
            .lsm => |*handle| handle.abandonAfterCrash(),
        }
        self.* = undefined;
    }

    pub fn sync(self: *StoreOwner, force: bool) !void {
        switch (self.*) {
            .lsm => |*handle| try handle.backend.sync(force),
        }
    }

    fn checkpointLsmWalAfterDurableBoundary(self: *StoreOwner) !void {
        switch (self.*) {
            .lsm => |*handle| try handle.backend.checkpointWalAfterDurableBoundary(),
        }
    }

    fn pinNativeCheckpoint(self: *StoreOwner) !lsm_backend.Backend.NativeCheckpoint {
        return switch (self.*) {
            .lsm => |*handle| try handle.backend.pinNativeCheckpoint(),
        };
    }

    fn syncCommitDurability(self: *StoreOwner) !DurabilitySyncStats {
        return switch (self.*) {
            // The LSM transaction has already appended and fsynced its replay
            // WAL. Sync that durable boundary without forcing an unrelated
            // memtable flush and compaction build on every outer WAL append.
            .lsm => |*handle| blk: {
                const stats = try handle.backend.syncReplayStateWithStats();
                break :blk .{
                    .segment_syncs = stats.segment_syncs,
                    .index_syncs = stats.index_syncs,
                };
            },
        };
    }

    fn commitProvidesDurability(self: *const StoreOwner) bool {
        return switch (self.*) {
            .lsm => |*handle| handle.backend.commitProvidesDurability(),
        };
    }

    fn lsmWriteStatsSnapshot(self: *const StoreOwner) ?lsm_backend.Backend.WriteStats {
        return switch (self.*) {
            .lsm => |*handle| handle.backend.snapshotWriteStats(),
        };
    }

    fn commitStatsSnapshot(self: *StoreOwner) ?CommitStats {
        return switch (self.*) {
            .lsm => null,
        };
    }

    fn runtimeNamespaceStore(self: StoreOwner, allocator: Allocator) !backend_erased.NamespaceStore {
        return switch (self) {
            .lsm => |handle| try handle.backend.runtimeNamespaceStore(allocator),
        };
    }
};

pub const WAL = struct {
    store: backend_erased.NamespaceStore,
    store_owner: StoreOwner,
    directory_keys_mount: ?*directory_keys.Mount = null,
    next_lsn: std.atomic.Value(u64),
    // Lower bound maintained under exclusive writer admission. Reopened
    // timelines discover their retained prefix on the first truncation.
    prefix_floor: ?u64 = null,
    // An ambiguous backend commit can leave both data and next-LSN metadata
    // ahead of the in-memory cursor. Reopen before admitting another writer.
    recovery_required: std.atomic.Value(bool) = .init(false),
    group_commit_window_ns: u64,
    group_commit_max_requests: usize,
    commit_completion_delay_ns: u64,
    sync_after_commit: bool,
    // Protected by mutex. A successful sync covers earlier committed keys too.
    idempotent_completion_pending: bool = false,
    clock: storage_sim.Clock,
    commit_scheduler: storage_sim.CompletionScheduler,
    // WAL's synchronous API has no scheduling dependency. This context parks
    // callers without starting executor workers; all condition users share it.
    sync_io: std.Io = if (@import("builtin").os.tag == .freestanding)
        .failing
    else
        std.Io.Threaded.global_single_threaded.io(),
    mutex: std.Io.Mutex = .init,
    completed: std.Io.Condition = .init,
    coordinator_active: bool = false,
    exclusive_waiters: usize = 0,
    pending_head: ?*AppendRequest = null,
    pending_tail: ?*AppendRequest = null,
    stats: WalStats = .{},

    pub const BackendStore = backend_adapter.Store(WAL, Txn, Txn, Txn, .{
        .capabilities = backendCapabilities,
        .begin_read = beginReadTxn,
        .begin_write = beginWriteTxn,
        .begin_batch = beginWriteTxn,
    });

    const Txn = struct {
        inner: union(enum) {
            read: backend_erased.NamespaceReadTxn,
            write: backend_erased.NamespaceWriteTxn,
        },

        const CursorAdapter = backend_erased.Cursor;
        const ReadAdapter = backend_adapter.ReadTxn(Txn, CursorAdapter, .{
            .abort = abort,
            .get = get,
            .open_cursor = openCursorAdapter,
        });
        const WriteAdapter = backend_adapter.WriteTxn(Txn, CursorAdapter, .{
            .abort = abort,
            .commit = commit,
            .get = get,
            .put = put,
            .delete = delete,
            .open_cursor = openCursorAdapter,
        });

        fn abort(self: *Txn) void {
            switch (self.inner) {
                .read => |*txn| txn.abort(),
                .write => |*txn| txn.abort(),
            }
            self.* = undefined;
        }

        fn commit(self: *Txn) !void {
            switch (self.inner) {
                .read => return error.ReadOnlyTransaction,
                .write => |*txn| try txn.commit(),
            }
            self.* = undefined;
        }

        fn get(self: *Txn, key: []const u8) ![]const u8 {
            return switch (self.inner) {
                .read => |*txn| try txn.get(default_namespace, key),
                .write => |*txn| try txn.get(default_namespace, key),
            };
        }

        fn put(self: *Txn, key: []const u8, value: []const u8) !void {
            switch (self.inner) {
                .read => return error.ReadOnlyTransaction,
                .write => |*txn| try txn.put(default_namespace, key, value),
            }
        }

        pub fn appendPut(self: *Txn, key: []const u8, value: []const u8) !void {
            switch (self.inner) {
                .read => return error.ReadOnlyTransaction,
                .write => |*txn| try txn.appendPut(default_namespace, key, value),
            }
        }

        fn delete(self: *Txn, key: []const u8) !void {
            switch (self.inner) {
                .read => return error.ReadOnlyTransaction,
                .write => |*txn| try txn.delete(default_namespace, key),
            }
        }

        fn cursor(self: *Txn) !CursorAdapter {
            return try self.openCursorAdapter();
        }

        fn openCursorAdapter(self: *Txn) !CursorAdapter {
            return switch (self.inner) {
                .read => |*txn| try txn.openCursor(default_namespace),
                .write => |*txn| try txn.openCursor(default_namespace),
            };
        }

        fn readAdapter(self: *Txn) ReadAdapter {
            return ReadAdapter.init(self);
        }

        fn writeAdapter(self: *Txn) WriteAdapter {
            return WriteAdapter.init(self);
        }
    };

    fn beginReadTxn(self: *WAL) !Txn {
        return .{
            .inner = .{
                .read = try self.store.beginRead(),
            },
        };
    }

    fn commitWrite(self: *WAL, txn: *Txn, caller_progress: ?*backend_types.CommitProgress) !void {
        var progress: backend_types.CommitProgress = .{};
        const parent = backend_types.commit_progress;
        backend_types.commit_progress = &progress;
        defer backend_types.commit_progress = parent;
        txn.commit() catch |err| {
            if (progress.maybe_applied) {
                if (caller_progress) |outer| outer.maybe_applied = true;
                self.recovery_required.store(true, .release);
            }
            return err;
        };
    }

    fn beginWriteTxn(self: *WAL) !Txn {
        if (self.recovery_required.load(.acquire)) return error.CorruptWal;
        return .{
            .inner = .{
                .write = try self.store.beginWrite(),
            },
        };
    }

    // Memtable nodes, filters and run indexes survive many WAL operations.
    // Use a process-lifetime allocator that packs small objects, including
    // when the WAL is owned by a worker other than the opening thread.
    fn storeAllocator() Allocator {
        return platform.allocator.processAllocator(platform.allocator.concurrentFallback());
    }

    /// Open or create a WAL at the given path.
    pub fn open(path: [*:0]const u8, opts: WalOptions) !WAL {
        var physical = opts;
        const mount = if (opts.directory_keyring) |keys| blk: {
            if (opts.resolvedBackend() != .lsm or opts.no_sync or opts.lsm_options.directory_key != null or
                opts.lsm_options.wal_protection != null) return error.UnsupportedKernelWalOptions;
            const owned = try directory_keys.Mount.initReplica(storeAllocator(), keys);
            physical.lsm_options.backend.create_if_missing = physical.lsm_options.backend.create_if_missing and keys.create_if_missing;
            physical.lsm_options.directory_key = owned.root();
            break :blk owned;
        } else null;
        errdefer if (mount) |owned| owned.deinit();
        var store_owner = try openStoreOwner(storeAllocator(), path, physical);
        errdefer store_owner.close(storeAllocator());

        var store = try store_owner.runtimeNamespaceStore(storeAllocator());
        errdefer store.deinit();

        // Scan for the highest existing LSN
        var read_txn = Txn{
            .inner = .{
                .read = try store.beginRead(),
            },
        };
        defer read_txn.abort();

        var next_lsn: u64 = 1;
        if (try readNextLsnMeta(&read_txn)) |stored_next_lsn| {
            next_lsn = stored_next_lsn;
        }
        var cur = try read_txn.cursor();
        defer cur.close();
        cur.setKeysOnly();

        cur.setKeysOnly();
        const last = try cur.last();

        if (last) |entry| {
            if (entry.key.len == 8) {
                const lsn = std.mem.readInt(u64, entry.key[0..8], .big);
                next_lsn = @max(next_lsn, lsn + 1);
            }
        }
        const sync_after_commit = !opts.no_sync and !store_owner.commitProvidesDurability();

        return .{
            .store = store,
            .store_owner = store_owner,
            .directory_keys_mount = mount,
            .next_lsn = .init(next_lsn),
            .prefix_floor = if (next_lsn == 1) 1 else null,
            .group_commit_window_ns = opts.group_commit_window_ns,
            .group_commit_max_requests = @max(@as(usize, 1), opts.group_commit_max_requests),
            .commit_completion_delay_ns = resolvedCommitCompletionDelayNs(opts),
            .sync_after_commit = sync_after_commit,
            .clock = opts.clock,
            .commit_scheduler = opts.commit_scheduler,
        };
    }

    pub fn close(self: *WAL) void {
        self.store.deinit();
        self.store_owner.close(storeAllocator());
        if (self.directory_keys_mount) |mount| mount.deinit();
        self.* = undefined;
    }

    /// Releases in-memory ownership without flushing or finalizing storage.
    /// Crash simulators must use this after rolling storage back to its last
    /// durable state; a normal close would let the stale pre-crash owner write
    /// into the recovered generation.
    pub fn abandonAfterCrash(self: *WAL) void {
        self.store.deinit();
        self.store_owner.abandonAfterCrash(storeAllocator());
        if (self.directory_keys_mount) |mount| mount.deinit();
        self.* = undefined;
    }

    fn backendCapabilities(_: *WAL) backend_types.Capabilities {
        return .{
            .ordered_ranges = true,
            .reverse_ranges = true,
            .cursors = true,
            .native_namespaces = false,
            .write_batches = .atomic,
            .single_writer = true,
            .read_snapshots = .snapshot,
        };
    }

    pub fn backendStore(self: *WAL) BackendStore {
        return BackendStore.init(self);
    }

    /// Allocation-free static admission for one ordinary append. This is not
    /// a capacity reservation: transient retention pressure and I/O failures
    /// still belong to append/recovery. Reject permanently impossible sizes
    /// before a caller commits an obligation to publish them.
    pub fn admitAppendBytes(self: *const WAL, data_len: usize) !void {
        if (data_len > std.math.maxInt(u32) - 8) return error.WalRecordTooLarge;
        const value_len = try std.math.add(usize, data_len, 8);
        const Length = struct { len: usize };
        const Entry = struct { namespace_name: ?[]const u8 = null, key: Length, value: Length };
        const State = struct {
            value_len: usize,
            pub fn entryCount(_: @This()) usize {
                return 2;
            }
            pub fn entryAt(state: @This(), index: usize) Entry {
                return if (index == 0)
                    .{ .key = .{ .len = 8 }, .value = .{ .len = state.value_len } }
                else
                    .{ .key = .{ .len = meta_next_lsn_key.len }, .value = .{ .len = 8 } };
            }
        };
        // Check arithmetic before the physical codec's length-only walk.
        _ = try std.math.add(usize, value_len, 128);
        const encoded = lsm_backend.wal.encodedStateRecordLen(State{ .value_len = value_len });
        switch (self.store_owner) {
            .lsm => |handle| {
                const opts = handle.backend.options;
                if (opts.backend.read_only) return error.ReadOnly;
                if (opts.wal_enabled and handle.backend.root_dir != null and
                    opts.wal_hard_limit_bytes != 0 and encoded > opts.wal_hard_limit_bytes)
                    return error.WalRecordTooLarge;
            },
        }
    }

    /// Append opaque data. Returns assigned LSN. Durable after return.
    pub fn recordQuePaxaFrame(size: usize) void {
        @import("write_amplification_trace.zig").Process.record(.quepaxa_bytes, size);
    }

    pub fn append(self: *WAL, data: []const u8) !u64 {
        const result = try self.appendBatch(&.{data});
        return result.first_lsn;
    }

    /// Append with an explicit sync boundary even when ordinary commits are
    /// configured for asynchronous durability. A synchronous WAL commit has
    /// already persisted its replay state and needs no LSM checkpoint here.
    pub fn appendSynced(self: *WAL, data: []const u8) !u64 {
        return self.appendSyncedEntries(&.{data});
    }

    pub fn appendSyncedPair(self: *WAL, first: []const u8, second: []const u8) !u64 {
        return self.appendSyncedEntries(&.{ first, second });
    }

    pub fn appendSyncedTriple(self: *WAL, first: []const u8, second: []const u8, third: []const u8) !u64 {
        return self.appendSyncedEntries(&.{ first, second, third });
    }

    pub fn appendSyncedEntries(self: *WAL, entries: []const []const u8) !u64 {
        if (entries.len == 0) return error.InvalidArgument;
        const result = try self.appendBatch(entries);
        if (!self.store_owner.commitProvidesDurability()) try self.sync(true);
        return result.first_lsn;
    }

    /// Choose the first LSN of an empty timeline in the append coordinator.
    pub fn appendAt(self: *WAL, expected_lsn: u64, data: []const u8) !u64 {
        if (expected_lsn == 0) return error.WalLsnMismatch;
        return (try self.appendEntries(&.{data}, expected_lsn)).first_lsn;
    }

    /// Append multiple entries in one durable transaction. Returns the assigned
    /// contiguous LSN range.
    pub fn appendBatch(self: *WAL, entries: []const []const u8) !BatchAppendResult {
        return self.appendEntries(entries, null);
    }

    fn appendEntries(self: *WAL, entries: []const []const u8, initial_lsn: ?u64) !BatchAppendResult {
        if (entries.len == 0) {
            return .{ .first_lsn = self.nextLsn(), .count = 0 };
        }

        const wait_started = self.nowNs();
        var request = AppendRequest{ .entries = entries, .initial_lsn = initial_lsn };

        self.mutex.lockUncancelable(self.sync_io);

        while (self.exclusive_waiters != 0) self.completed.waitUncancelable(self.sync_io, &self.mutex);

        if (initial_lsn == null) {
            if (entries.len == 1) {
                self.stats.append_calls += 1;
            } else {
                self.stats.append_batch_calls += 1;
            }
            self.stats.logical_entries += entries.len;
        }

        self.enqueueAppendRequestLocked(&request);
        const leader = if (!self.coordinator_active) blk: {
            self.coordinator_active = true;
            break :blk true;
        } else false;
        self.mutex.unlock(self.sync_io);

        if (leader) {
            self.driveAppendCoordinator();
        }

        self.mutex.lockUncancelable(self.sync_io);
        while (!request.done) {
            self.completed.waitUncancelable(self.sync_io, &self.mutex);
        }

        self.stats.total_wait_ns += self.elapsedSince(wait_started);
        self.mutex.unlock(self.sync_io);
        if (request.err) |err| {
            if (request.maybe_applied) {
                if (backend_types.commit_progress) |progress| progress.maybe_applied = true;
            }
            return err;
        }
        var length: u64 = 0;
        for (entries) |entry| length +|= entry.len;
        @import("write_amplification_trace.zig").Process.record(.wal_payload_bytes, length);
        return request.result;
    }

    // An exclusive operation drains the already-admitted appenders. Keep new
    // arrivals outside the queue until that drain and the exclusive write end.
    fn lockExclusiveWriter(self: *WAL) void {
        self.mutex.lockUncancelable(self.sync_io);
        if (!self.coordinator_active) return;
        self.exclusive_waiters += 1;
        while (self.coordinator_active) {
            self.completed.waitUncancelable(self.sync_io, &self.mutex);
        }
        self.exclusive_waiters -= 1;
        if (self.exclusive_waiters == 0) self.completed.broadcast(self.sync_io);
    }

    /// Append one entry exactly once for `idempotency_key`.
    ///
    /// A retry with the same digest returns the original LSN without appending.
    /// Reusing the key for different bytes fails closed. The compact key index
    /// is deliberately retained when old WAL payloads are truncated, preserving
    /// replay safety without retaining the unbounded receipt bodies.
    pub fn appendIdempotent(
        self: *WAL,
        idempotency_key: []const u8,
        digest: []const u8,
        data: []const u8,
    ) !IdempotentAppendResult {
        if (idempotency_key.len == 0 or idempotency_key.len > 1024 or digest.len == 0 or digest.len > 1024)
            return error.InvalidIdempotencyKey;
        const metadata_key = try idempotencyMetadataKeyAlloc(idempotency_key);
        defer std.heap.page_allocator.free(metadata_key);

        self.lockExclusiveWriter();
        defer self.mutex.unlock(self.sync_io);

        const result: IdempotentAppendResult = committed: {
            var txn = try self.beginWriteTxn();
            errdefer txn.abort();
            if (txn.get(metadata_key)) |raw| {
                const existing = try decodeIdempotencyMetadata(raw);
                if (!std.mem.eql(u8, existing.digest, digest)) return error.IdempotencyConflict;
                txn.abort();
                break :committed .{ .lsn = existing.lsn, .appended = false };
            } else |err| switch (err) {
                error.NotFound => {},
                else => return err,
            }

            const lsn = self.nextLsn();
            const next_lsn = try std.math.add(u64, lsn, 1);
            try putEncodedEntry(&txn, lsn, data);
            try putNextLsnMeta(&txn, next_lsn);
            const metadata = try encodeIdempotencyMetadataAlloc(digest, lsn);
            defer std.heap.page_allocator.free(metadata);
            try txn.put(metadata_key, metadata);
            try self.commitWrite(&txn, backend_types.commit_progress);
            self.next_lsn.store(next_lsn, .release);
            break :committed .{ .lsn = lsn, .appended = true };
        };
        if (result.appended or self.idempotent_completion_pending) {
            self.idempotent_completion_pending = true;
            errdefer if (backend_types.commit_progress) |progress| {
                progress.maybe_applied = true;
            };
            if (self.sync_after_commit) _ = try self.store_owner.syncCommitDurability();
            try self.waitForCommitCompletion(self.commit_completion_delay_ns);
            self.idempotent_completion_pending = false;
        }
        return result;
    }

    /// Test-only corruption hook used by higher-level durable protocols to
    /// prove that a missing/torn tail is detected rather than silently skipped.
    pub fn injectCorruptEntryForTest(self: *WAL, lsn: u64) !void {
        if (!builtin.is_test) return error.Unsupported;
        if (lsn == 0 or lsn > self.lastLsn()) return error.InvalidLsn;
        self.lockExclusiveWriter();
        defer self.mutex.unlock(self.sync_io);
        {
            var txn = try self.beginWriteTxn();
            errdefer txn.abort();
            const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
            try txn.put(&key, &[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 });
            try self.commitWrite(&txn, backend_types.commit_progress);
        }
        if (self.sync_after_commit) _ = try self.store_owner.syncCommitDurability();
    }

    pub fn statsSnapshot(self: *WAL) WalStats {
        self.mutex.lockUncancelable(self.sync_io);
        defer self.mutex.unlock(self.sync_io);
        return self.stats;
    }

    pub fn commitStatsSnapshot(self: *WAL) ?CommitStats {
        return self.store_owner.commitStatsSnapshot();
    }

    pub fn fullStatsSnapshot(self: *WAL) FullStats {
        return .{
            .wal = self.statsSnapshot(),
            .commit = self.commitStatsSnapshot(),
        };
    }

    pub fn sync(self: *WAL, force: bool) !void {
        try self.store_owner.sync(force);
    }

    /// Manifest the physical LSM generation which backs this logical WAL.
    /// Native capture uses the resulting immutable runs and deliberately omits
    /// the appendable physical WAL payloads.
    pub fn checkpointLsmWalAfterDurableBoundary(self: *WAL) !void {
        self.lockExclusiveWriter();
        defer self.mutex.unlock(self.sync_io);
        try self.store_owner.checkpointLsmWalAfterDurableBoundary();
    }

    /// Retains an immutable physical generation after all logical WAL writes
    /// admitted before the caller's revision fence have completed.
    pub fn pinNativeCheckpoint(self: *WAL) !lsm_backend.Backend.NativeCheckpoint {
        self.mutex.lockUncancelable(self.sync_io);
        defer self.mutex.unlock(self.sync_io);
        // Native capture reaches this method only after backend-runtime replay
        // admission and the DB revision fence have drained prior append work.
        // Never spin or sleep an OS thread if that contract is violated.
        if (self.coordinator_active or self.pending_head != null)
            return error.WalAppendInProgress;
        return try self.store_owner.pinNativeCheckpoint();
    }

    /// Truncate all entries with LSN <= the given value.
    pub fn truncate(self: *WAL, up_to_lsn: u64) !void {
        self.lockExclusiveWriter();
        defer self.mutex.unlock(self.sync_io);
        var txn = try self.beginWriteTxn();
        errdefer txn.abort();

        // A write cursor must pin a snapshot of the entire mutable
        // memtable, including the checkpoint that just replaced this prefix.
        // For a bounded run of assigned LSNs, delete their big-endian keys
        // directly. Keep the cursor for unknown or very sparse histories.
        const end = @min(self.nextLsn(), up_to_lsn +| 1);
        if (self.prefix_floor) |first| {
            if (end <= first) {
                txn.abort();
                return;
            }
            if (end - first <= 4096) {
                var lsn = first;
                while (lsn < end) : (lsn += 1) {
                    const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
                    txn.delete(&key) catch |err| switch (err) {
                        error.NotFound => continue,
                        else => return err,
                    };
                }
                try self.commitWrite(&txn, backend_types.commit_progress);
                self.prefix_floor = end;
                return;
            }
        }

        var to_delete = std.ArrayListUnmanaged([8]u8).empty;
        defer to_delete.deinit(std.heap.page_allocator);

        {
            var cur = try txn.cursor();
            defer cur.close();
            // A superseded checkpoint can span many blocks. Tombstones
            // require only LSN keys, never the payload or its backing pages.
            cur.setKeysOnly();

            var maybe_entry = try cur.first();
            while (maybe_entry) |entry| {
                if (entry.key.len != 8) {
                    maybe_entry = try cur.next();
                    continue;
                }
                const lsn = std.mem.readInt(u64, entry.key[0..8], .big);
                if (lsn > up_to_lsn) break;

                var key: [8]u8 = undefined;
                @memcpy(&key, entry.key[0..8]);
                try to_delete.append(std.heap.page_allocator, key);

                maybe_entry = try cur.next();
            }
        }

        for (to_delete.items) |key| {
            txn.delete(&key) catch |err| switch (err) {
                error.NotFound => continue,
                else => return err,
            };
        }

        try self.commitWrite(&txn, backend_types.commit_progress);
        self.prefix_floor = end;
    }

    /// Truncate all entries with LSN > the given value and move the append
    /// cursor back to keep_lsn + 1. Used by timeline rewind workflows that must
    /// discard divergent suffix records before following a promoted timeline.
    pub fn truncateAfter(self: *WAL, keep_lsn: u64) !void {
        self.lockExclusiveWriter();
        defer self.mutex.unlock(self.sync_io);

        const next_lsn = try std.math.add(u64, keep_lsn, 1);
        // An uncertain append can leave the durable cursor ahead of this one.
        if (self.recovery_required.load(.acquire)) return error.CorruptWal;
        if (next_lsn >= self.nextLsn()) return;

        var txn = try self.beginWriteTxn();
        errdefer txn.abort();

        var to_delete = std.ArrayListUnmanaged([8]u8).empty;
        defer to_delete.deinit(std.heap.page_allocator);

        {
            var cur = try txn.cursor();
            defer cur.close();
            // A superseded checkpoint can span many blocks. Tombstones
            // require only LSN keys, never the payload or its backing pages.
            cur.setKeysOnly();

            const start_key = std.mem.toBytes(std.mem.nativeToBig(u64, next_lsn));
            var maybe_entry = try cur.seekAtOrAfter(&start_key);
            while (maybe_entry) |entry| {
                if (entry.key.len != 8) break;

                var key: [8]u8 = undefined;
                @memcpy(&key, entry.key[0..8]);
                try to_delete.append(std.heap.page_allocator, key);

                maybe_entry = try cur.next();
            }
        }

        for (to_delete.items) |key| {
            txn.delete(&key) catch |err| switch (err) {
                error.NotFound => continue,
                else => return err,
            };
        }
        try putNextLsnMeta(&txn, next_lsn);
        try self.commitWrite(&txn, backend_types.commit_progress);
        if (self.prefix_floor) |first| self.prefix_floor = @min(first, next_lsn);
        self.next_lsn.store(next_lsn, .release);
    }

    /// Iterate entries from a given LSN (inclusive). Caller owns returned slice.
    pub fn iterateFrom(self: *WAL, alloc: Allocator, from_lsn: u64) ![]WalEntry {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        var entries = std.ArrayListUnmanaged(WalEntry).empty;
        defer entries.deinit(alloc);
        errdefer for (entries.items) |entry| alloc.free(entry.data);

        var cur = try txn.cursor();
        defer cur.close();

        const start_key = std.mem.toBytes(std.mem.nativeToBig(u64, from_lsn));
        var maybe_entry = try cur.seekAtOrAfter(&start_key);
        while (maybe_entry) |entry| {
            if (entry.key.len != 8) break;
            const lsn = std.mem.readInt(u64, entry.key[0..8], .big);
            const decoded = decodeWalValue(entry.value);
            if (decoded) |data| {
                try entries.ensureUnusedCapacity(alloc, 1);
                entries.appendAssumeCapacity(.{
                    .lsn = lsn,
                    .data = try alloc.dupe(u8, data),
                });
            } else |err| switch (err) {
                error.CorruptWal => {},
            }

            maybe_entry = try cur.next();
        }

        return entries.toOwnedSlice(alloc);
    }

    /// Read one retained entry by exact LSN. Caller owns the returned data.
    pub fn readAt(self: *WAL, alloc: Allocator, lsn: u64) !?WalEntry {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
        const value = txn.get(&key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        const decoded = decodeWalValue(value) catch |err| switch (err) {
            error.CorruptWal => return error.CorruptWal,
        };
        return .{
            .lsn = lsn,
            .data = try alloc.dupe(u8, decoded),
        };
    }

    /// Import ScanAction from docstore for consistent API.
    pub const ScanAction = @import("docstore.zig").DocStore.ScanAction;

    /// Streaming callback-based iteration from a given LSN. Constant memory.
    /// Callback receives borrowed entry data (valid only during the call).
    pub fn iterateFromStreaming(
        self: *WAL,
        from_lsn: u64,
        callback: *const fn (entry: WalEntry) anyerror!ScanAction,
    ) !void {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        var cur = try txn.cursor();
        defer cur.close();

        const start_key = std.mem.toBytes(std.mem.nativeToBig(u64, from_lsn));
        var maybe_entry = try cur.seekAtOrAfter(&start_key);
        if (maybe_entry == null) return;

        while (maybe_entry) |entry| {
            if (entry.key.len != 8) return;
            const lsn = std.mem.readInt(u64, entry.key[0..8], .big);
            const decoded = decodeWalValue(entry.value);
            if (decoded) |data| {
                const action = try callback(.{ .lsn = lsn, .data = data });
                if (action == .stop) return;
            } else |err| switch (err) {
                error.CorruptWal => {},
            }

            maybe_entry = try cur.next();
        }
    }

    pub fn iterateFromStreamingWithContext(
        self: *WAL,
        from_lsn: u64,
        context: anytype,
        comptime callback: fn (@TypeOf(context), WalEntry) anyerror!ScanAction,
    ) !void {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        var cur = try txn.cursor();
        defer cur.close();

        const start_key = std.mem.toBytes(std.mem.nativeToBig(u64, from_lsn));
        var maybe_entry = try cur.seekAtOrAfter(&start_key);
        if (maybe_entry == null) return;

        while (maybe_entry) |entry| {
            if (entry.key.len != 8) return;
            const lsn = std.mem.readInt(u64, entry.key[0..8], .big);
            const decoded = decodeWalValue(entry.value);
            if (decoded) |data| {
                const action = try callback(context, .{ .lsn = lsn, .data = data });
                if (action == .stop) return;
            } else |err| switch (err) {
                error.CorruptWal => {},
            }

            maybe_entry = try cur.next();
        }
    }

    /// The authenticated directory UUID survives a KEK rewrap. Neither the
    /// wrapping key name nor the local mount path identifies a WAL history.
    pub fn directoryStoreId(self: *const WAL) !?[16]u8 {
        const backend = self.store_owner.lsm.backend;
        if (backend.owned_directory_protection) |protection| return protection.scope_id;
        if (self.directory_keys_mount != null or backend.options.wal_protection != null)
            return error.LsmDirectoryKeyRequired;
        return null;
    }

    /// Current highest LSN (0 if empty).
    pub fn lastLsn(self: *const WAL) u64 {
        return self.nextLsn() -| 1;
    }

    pub fn nextLsn(self: *const WAL) u64 {
        return self.next_lsn.load(.acquire);
    }

    pub fn lastLsnSnapshot(self: *const WAL) u64 {
        return self.lastLsn();
    }

    fn enqueueAppendRequestLocked(self: *WAL, request: *AppendRequest) void {
        request.next = null;
        if (self.pending_tail) |tail| {
            tail.next = request;
        } else {
            self.pending_head = request;
        }
        self.pending_tail = request;
    }

    fn drainPendingRequestsLocked(self: *WAL) CommitBatch {
        var batch = CommitBatch{};
        while (self.pending_head) |request| {
            // A timeline bootstrap has its own precondition and result.
            if (batch.head != null and (request.initial_lsn != null or batch.head.?.initial_lsn != null)) break;
            self.pending_head = request.next;
            if (self.pending_head == null) self.pending_tail = null;

            request.next = null;
            if (batch.tail) |tail| {
                tail.next = request;
            } else {
                batch.head = request;
            }
            batch.tail = request;
            batch.request_count += 1;
            batch.entry_count += request.entries.len;

            if (batch.request_count >= self.group_commit_max_requests) break;
        }
        return batch;
    }

    fn driveAppendCoordinator(self: *WAL) void {
        while (true) {
            var coalesce_ns: u64 = 0;
            self.mutex.lockUncancelable(self.sync_io);
            const should_wait = self.shouldCoalesceWaitLocked();
            const wait_ns = if (should_wait) self.effectiveCoalesceWindowNsLocked() else 0;
            self.mutex.unlock(self.sync_io);

            if (wait_ns > 0) {
                const coalesce_started = self.nowNs();
                self.sleepNs(wait_ns);
                coalesce_ns = self.elapsedSince(coalesce_started);
            }

            self.mutex.lockUncancelable(self.sync_io);
            const batch = self.drainPendingRequestsLocked();
            self.mutex.unlock(self.sync_io);

            if (batch.head == null) {
                self.mutex.lockUncancelable(self.sync_io);
                self.coordinator_active = false;
                self.completed.broadcast(self.sync_io);
                self.mutex.unlock(self.sync_io);
                return;
            }

            // The coordinator may execute a different caller's transaction.
            var progress: backend_types.CommitProgress = .{};
            const attempt = self.commitAppendBatch(batch, &progress);

            self.mutex.lockUncancelable(self.sync_io);
            self.recordCommitStatsLocked(batch, attempt, coalesce_ns);

            var offset: usize = 0;
            var current = batch.head;
            while (current) |request| {
                current = request.next;
                request.done = true;
                switch (attempt.result) {
                    .success => |success| {
                        request.result = .{
                            .first_lsn = success.first_lsn + offset,
                            .count = request.entries.len,
                        };
                        offset += request.entries.len;
                        request.err = null;
                    },
                    .failure => |err| {
                        request.err = err;
                        request.maybe_applied = progress.maybe_applied;
                    },
                }
            }

            if (self.pending_head == null) {
                self.coordinator_active = false;
            }
            const should_continue = self.coordinator_active;
            self.completed.broadcast(self.sync_io);
            self.mutex.unlock(self.sync_io);

            if (!should_continue) return;
        }
    }

    fn shouldCoalesceWaitLocked(self: *WAL) bool {
        if (self.group_commit_window_ns == 0) return false;
        const head = self.pending_head orelse return false;
        return head.next == null and head.initial_lsn == null and self.exclusive_waiters == 0;
    }

    fn effectiveCoalesceWindowNsLocked(self: *WAL) u64 {
        if (self.group_commit_window_ns == 0) return 0;
        const avg_commit_ns = if (self.stats.physical_commits == 0)
            0
        else
            self.stats.total_commit_ns / self.stats.physical_commits;
        const baseline_ns = if (avg_commit_ns > 0)
            avgCommitWindowNs(avg_commit_ns)
        else
            initialCommitWindowNs(self.group_commit_window_ns);
        return @min(self.group_commit_window_ns, baseline_ns);
    }

    fn commitAppendBatch(self: *WAL, batch: CommitBatch, progress: *backend_types.CommitProgress) CommitAttempt {
        var stats = CommitRunStats{
            .request_count = batch.request_count,
            .entry_count = batch.entry_count,
        };
        const cursor = self.nextLsn();
        const initial = batch.head.?.initial_lsn;
        if (initial != null and cursor != 1) return .{ .result = .{ .failure = error.WalLsnMismatch }, .stats = stats };
        const first_lsn = initial orelse cursor;
        const entry_count = std.math.cast(u64, batch.entry_count) orelse return .{
            .result = .{ .failure = error.Overflow },
            .stats = stats,
        };
        _ = std.math.add(u64, first_lsn, entry_count) catch return .{
            .result = .{ .failure = error.Overflow },
            .stats = stats,
        };
        var lsn = first_lsn;

        const txn_open_started = self.nowNs();
        var txn = self.beginWriteTxn() catch |err| {
            stats.txn_open_ns = self.elapsedSince(txn_open_started);
            return .{
                .result = .{ .failure = err },
                .stats = stats,
            };
        };
        stats.txn_open_ns = self.elapsedSince(txn_open_started);
        var request = batch.head;
        while (request) |current| : (request = current.next) {
            for (current.entries) |data| {
                const put_started = self.nowNs();
                putEncodedEntry(&txn, lsn, data) catch |err| {
                    txn.abort();
                    stats.put_ns += self.elapsedSince(put_started);
                    return .{
                        .result = .{ .failure = err },
                        .stats = stats,
                    };
                };
                stats.put_ns += self.elapsedSince(put_started);
                lsn += 1;
            }
        }

        putNextLsnMeta(&txn, lsn) catch |err| {
            txn.abort();
            return .{
                .result = .{ .failure = err },
                .stats = stats,
            };
        };

        const lsm_stats_before = self.store_owner.lsmWriteStatsSnapshot();
        const commit_started = self.nowNs();
        self.commitWrite(&txn, progress) catch |err| {
            txn.abort();
            stats.commit_ns = self.elapsedSince(commit_started);
            return .{
                .result = .{ .failure = err },
                .stats = stats,
            };
        };
        if (lsm_stats_before) |before| {
            const after = self.store_owner.lsmWriteStatsSnapshot().?;
            stats.inner_segment_syncs = after.wal_segment_syncs -| before.wal_segment_syncs;
            stats.inner_index_syncs = after.wal_index_syncs -| before.wal_index_syncs;
        }
        progress.maybe_applied = true;
        if (initial) |first| self.prefix_floor = first;
        self.next_lsn.store(lsn, .release);
        if (self.sync_after_commit) {
            const sync_stats = self.store_owner.syncCommitDurability() catch |err| {
                stats.commit_ns = self.elapsedSince(commit_started);
                return .{
                    .result = .{ .failure = err },
                    .stats = stats,
                };
            };
            stats.post_commit_segment_syncs += sync_stats.segment_syncs;
            stats.post_commit_index_syncs += sync_stats.index_syncs;
        }
        self.waitForCommitCompletion(self.commit_completion_delay_ns) catch |err| {
            stats.commit_ns = self.elapsedSince(commit_started);
            return .{
                .result = .{ .failure = err },
                .stats = stats,
            };
        };
        stats.commit_ns = self.elapsedSince(commit_started);

        return .{
            .result = .{
                .success = .{
                    .first_lsn = first_lsn,
                    .count = stats.entry_count,
                },
            },
            .stats = stats,
        };
    }

    fn recordCommitStatsLocked(self: *WAL, batch: CommitBatch, attempt: CommitAttempt, coalesce_ns: u64) void {
        // Bootstrap admission happens in the coordinator. A rejected position
        // never enters a storage transaction or contributes a logical entry.
        if (batch.head.?.initial_lsn != null) {
            if (attempt.result == .failure and attempt.result.failure == error.WalLsnMismatch) return;
            self.stats.append_calls += 1;
            self.stats.logical_entries += 1;
        }
        const stats = attempt.stats;
        self.stats.total_coalesce_ns += coalesce_ns;
        self.stats.physical_commits += 1;
        if (stats.request_count > 1) {
            self.stats.grouped_commits += 1;
            self.stats.grouped_requests += stats.request_count;
        }
        self.stats.max_requests_per_commit = @max(self.stats.max_requests_per_commit, stats.request_count);
        self.stats.max_entries_per_commit = @max(self.stats.max_entries_per_commit, stats.entry_count);
        self.stats.total_txn_open_ns += stats.txn_open_ns;
        self.stats.total_put_ns += stats.put_ns;
        self.stats.total_commit_ns += stats.commit_ns;
        self.stats.inner_segment_syncs += stats.inner_segment_syncs;
        self.stats.inner_index_syncs += stats.inner_index_syncs;
        self.stats.post_commit_segment_syncs += stats.post_commit_segment_syncs;
        self.stats.post_commit_index_syncs += stats.post_commit_index_syncs;
    }

    fn nowNs(self: *const WAL) u64 {
        return self.clock.nowNs();
    }

    fn elapsedSince(self: *const WAL, started: u64) u64 {
        return self.nowNs() - started;
    }

    fn sleepNs(self: *const WAL, ns: u64) void {
        self.clock.sleepNs(ns);
    }

    fn waitForCommitCompletion(self: *const WAL, ns: u64) !void {
        try self.commit_scheduler.waitNs(ns);
    }
};

fn openStoreOwner(alloc: Allocator, path: [*:0]const u8, opts: WalOptions) !StoreOwner {
    var lsm_options = opts.lsm_options;
    lsm_options.storage = opts.storage orelse lsm_options.storage;
    lsm_options.background_executor = null;
    if (lsm_options.run_partition_key == null and lsm_options.run_partition_prefix_bytes == 0) {
        lsm_options.run_partition_key = walRunPartition;
    }
    return switch (opts.resolvedBackend()) {
        .lsm => blk: {
            const path_slice = std.mem.span(path);
            const path_owned = try alloc.dupe(u8, path_slice);
            defer alloc.free(path_owned);
            const debug_open = lsmOpenDebugLogsEnabled();
            if (debug_open) {
                std.log.info(
                    "wal lsm open begin path={s} path_ptr=0x{x} owned_ptr=0x{x} storage_provided={any} read_only={any} no_sync={any}",
                    .{
                        path_owned,
                        @intFromPtr(path),
                        @intFromPtr(path_owned.ptr),
                        opts.storage != null,
                        opts.read_only,
                        opts.no_sync,
                    },
                );
            }
            if (opts.storage == null and !opts.read_only and opts.lsm_options.backend.create_if_missing) {
                var io_impl = std.Io.Threaded.init(alloc, .{});
                defer io_impl.deinit();
                try fs_paths.createDirPathPortable(io_impl.io(), path_owned);
                if (debug_open) std.log.info("wal lsm open ensured dir path={s}", .{path_owned});
            }

            if (opts.disable_compression) lsm_options.table_block_compression = .none;
            lsm_options.backend.read_only = opts.read_only;
            if (opts.read_only) lsm_options.backend.create_if_missing = false;
            lsm_options.backend.durability = if (opts.no_sync) .none else lsm_options.backend.durability;
            if (debug_open) {
                std.log.info(
                    "wal lsm backend handle open begin path={s} lsm_storage_provided={any} create_if_missing={any} durability={s}",
                    .{
                        path_owned,
                        lsm_options.storage != null,
                        lsm_options.backend.create_if_missing,
                        @tagName(lsm_options.backend.durability),
                    },
                );
            }
            var handle = try lsm_backend.BackendHandle.open(alloc, path_owned, lsm_options);
            if (debug_open) std.log.info("wal lsm backend handle open done path={s}", .{path_owned});
            errdefer handle.close();
            break :blk .{ .lsm = handle };
        },
        .lsm_memory => blk: {
            lsm_options.backend.durability = .none;
            var handle = try lsm_backend.BackendHandle.init(alloc, lsm_options);
            errdefer handle.close();
            break :blk .{ .lsm = handle };
        },
    };
}

fn resolvedCommitCompletionDelayNs(opts: WalOptions) u64 {
    if (opts.artificial_sync_delay_ns > 0) return opts.artificial_sync_delay_ns;
    if (!opts.model_commit_backend_completions) return 0;
    return modeledCommitBackendCompletionNs(opts.commit_backend);
}

fn modeledCommitBackendCompletionNs(commit_backend: CommitBackend) u64 {
    return switch (commit_backend) {
        .sync, .adaptive => 0,
        .worker_thread => 75 * std.time.ns_per_us,
        .async_io => 50 * std.time.ns_per_us,
    };
}

fn nowNs() u64 {
    return platform_time.monotonicNs();
}

fn elapsedSince(started: u64) u64 {
    return nowNs() - started;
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

fn avgCommitWindowNs(avg_commit_ns: u64) u64 {
    const min_window = 25 * std.time.ns_per_us;
    const max_window = 250 * std.time.ns_per_us;
    return std.math.clamp(avg_commit_ns / 2, min_window, max_window);
}

fn initialCommitWindowNs(configured_window_ns: u64) u64 {
    const max_initial_window = 2 * std.time.ns_per_ms;
    return @min(configured_window_ns, max_initial_window);
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    @import("antfly_platform").sync.lockYielding(mutex);
}

fn putWalValue(txn: anytype, key: []const u8, value: []const u8) !void {
    txn.appendPut(key, value) catch |err| switch (err) {
        error.Unsupported => try txn.put(key, value),
        else => return err,
    };
}

fn putEncodedEntry(txn: anytype, lsn: u64, data: []const u8) !void {
    const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
    const data_len: u32 = @intCast(data.len);
    const value_len = 4 + data.len + 4;
    const checksum = checksumForEntry(data_len, data);

    if (value_len <= large_entry_threshold) {
        var buf: [large_entry_threshold]u8 = undefined;
        encodeEntryValue(buf[0..value_len], data_len, data, checksum);
        try putWalValue(txn, &key, buf[0..value_len]);
        return;
    }

    const buf = try std.heap.page_allocator.alloc(u8, value_len);
    defer std.heap.page_allocator.free(buf);

    encodeEntryValue(buf, data_len, data, checksum);
    try putWalValue(txn, &key, buf);
}

// Every append atomically writes the one-byte cursor and an eight-byte
// big-endian LSN. Keep the cursor in its own compaction domain so it
// cannot make otherwise disjoint runs overlap on the foreground writer.
// A two-byte prefix is contiguous even for the idempotency keyspace.
fn walRunPartition(key: []const u8) []const u8 {
    return key[0..@min(2, key.len)];
}

const meta_next_lsn_key = [_]u8{0};
const idempotency_metadata_prefix = "\x00\x01wal-idempotency/";

const IdempotencyMetadata = struct {
    digest: []const u8,
    lsn: u64,
};

fn idempotencyMetadataKeyAlloc(key: []const u8) ![]u8 {
    const out = try std.heap.page_allocator.alloc(u8, idempotency_metadata_prefix.len + key.len);
    @memcpy(out[0..idempotency_metadata_prefix.len], idempotency_metadata_prefix);
    @memcpy(out[idempotency_metadata_prefix.len..], key);
    return out;
}

fn encodeIdempotencyMetadataAlloc(digest: []const u8, lsn: u64) ![]u8 {
    const digest_len: u16 = std.math.cast(u16, digest.len) orelse return error.InvalidIdempotencyKey;
    const out = try std.heap.page_allocator.alloc(u8, 2 + digest.len + 8);
    out[0..2].* = std.mem.toBytes(std.mem.nativeToLittle(u16, digest_len));
    @memcpy(out[2..][0..digest.len], digest);
    out[2 + digest.len ..][0..8].* = std.mem.toBytes(std.mem.nativeToLittle(u64, lsn));
    return out;
}

fn decodeIdempotencyMetadata(raw: []const u8) !IdempotencyMetadata {
    if (raw.len < 10) return error.Corrupted;
    const digest_len: usize = std.mem.readInt(u16, raw[0..2], .little);
    const lsn_offset = std.math.add(usize, 2, digest_len) catch return error.Corrupted;
    if (lsn_offset + 8 != raw.len) return error.Corrupted;
    const lsn = std.mem.readInt(u64, raw[lsn_offset..][0..8], .little);
    if (lsn == 0) return error.Corrupted;
    return .{ .digest = raw[2..lsn_offset], .lsn = lsn };
}

fn putNextLsnMeta(txn: anytype, next_lsn: u64) !void {
    const bytes = std.mem.toBytes(std.mem.nativeToLittle(u64, next_lsn));
    try txn.put(&meta_next_lsn_key, &bytes);
}

fn readNextLsnMeta(txn: anytype) !?u64 {
    const bytes = txn.get(&meta_next_lsn_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (bytes.len < 8) return error.Corrupted;
    return std.mem.readInt(u64, bytes[0..8], .little);
}

fn decodeWalValue(value: []const u8) error{CorruptWal}![]const u8 {
    if (value.len < 8) return error.CorruptWal;

    const data_len: usize = std.mem.readInt(u32, value[0..4], .little);
    const data_end = std.math.add(usize, 4, data_len) catch return error.CorruptWal;
    const crc_end = std.math.add(usize, data_end, 4) catch return error.CorruptWal;
    if (value.len < crc_end) return error.CorruptWal;

    const data = value[4..data_end];
    const stored_crc = std.mem.readInt(u32, value[data_end..][0..4], .little);

    var crc = Crc32.init();
    crc.update(value[0..4]);
    crc.update(data);
    if (crc.final() != stored_crc) return error.CorruptWal;

    return data;
}

fn encodeEntryValue(dst: []u8, data_len: u32, data: []const u8, checksum: u32) void {
    dst[0..4].* = std.mem.toBytes(std.mem.nativeToLittle(u32, data_len));
    @memcpy(dst[4..][0..data.len], data);
    dst[4 + data.len ..][0..4].* = std.mem.toBytes(std.mem.nativeToLittle(u32, checksum));
}

fn checksumForEntry(data_len: u32, data: []const u8) u32 {
    var crc = Crc32.init();
    crc.update(&std.mem.toBytes(std.mem.nativeToLittle(u32, data_len)));
    crc.update(data);
    return crc.final();
}

// ============================================================================
// Tests
// ============================================================================

fn walTmpPathWithSuffix(buf: []u8, suffix: []const u8) [*:0]const u8 {
    const base = "/tmp/antfly-wal-test-";
    const pid: u32 = @intCast(std.posix.system.getpid());
    const ts = nowNs();
    const nonce = nextWalTmpNonce();
    const slice = std.fmt.bufPrint(buf, "{s}{d}-{d}-{d}-{s}\x00", .{ base, pid, ts, nonce, suffix }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn walTmpPath(buf: []u8) [*:0]const u8 {
    return walTmpPathWithSuffix(buf, "default");
}

const WalSimEntry = struct {
    lsn: u64,
    data: []u8,
};

const WalSimCase = struct {
    label: []const u8,
    opts: WalOptions,
    seed: u64,
    steps: usize,
    allow_concurrent_pair: bool = false,
};

const WalSimAction = wal_sim_fixture.Action;
const WalCrashOutcome = wal_sim_fixture.CrashOutcome;

const WalReplaySummary = struct {
    visible_entries: usize,
    last_lsn: u64,
};

fn deinitWalSimModel(allocator: Allocator, model: *std.ArrayListUnmanaged(WalSimEntry)) void {
    for (model.items) |entry| allocator.free(entry.data);
    model.deinit(allocator);
}

fn expectedWalSummary(actions: []const WalSimAction) WalReplaySummary {
    var last_lsn: u64 = 0;
    var truncated: u64 = 0;
    for (actions) |action| switch (action) {
        .append => last_lsn += 1,
        .append_batch => |count| last_lsn += count,
        .concurrent_pair => last_lsn += 2,
        .truncate_and_verify_from => |range| truncated = @max(truncated, @min(last_lsn, range.up_to_lsn)),
        .verify_from, .reopen_and_verify_from => {},
    };
    return .{ .last_lsn = last_lsn, .visible_entries = @intCast(last_lsn - truncated) };
}

fn truncateWalSimModel(
    allocator: Allocator,
    model: *std.ArrayListUnmanaged(WalSimEntry),
    up_to_lsn: u64,
) void {
    var kept: usize = 0;
    for (model.items) |entry| {
        if (entry.lsn <= up_to_lsn) {
            allocator.free(entry.data);
            continue;
        }
        model.items[kept] = entry;
        kept += 1;
    }
    model.items.len = kept;
}

fn walSimLastLsn(next_lsn: u64) u64 {
    return if (next_lsn <= 1) 0 else next_lsn - 1;
}

fn walSimPayload(
    allocator: Allocator,
    case_label: []const u8,
    step: usize,
    slot: usize,
) ![]u8 {
    return std.fmt.allocPrint(allocator, "{s}-step-{d}-slot-{d}", .{
        case_label,
        step,
        slot,
    });
}

fn walSimVerifyFrom(random: std.Random, next_lsn: u64) u64 {
    const max = next_lsn + 1;
    return if (max <= 1) 1 else random.uintLessThanBiased(u64, max) + 1;
}

fn nextWalSimAction(
    random: std.Random,
    model: []const WalSimEntry,
    runtime_next_lsn: u64,
    allow_concurrent_pair: bool,
) WalSimAction {
    const action = random.uintLessThanBiased(u8, 100);

    if (action < 24 or runtime_next_lsn == 1) return .append;
    if (action < 48) return .{ .append_batch = @intCast(2 + random.uintLessThanBiased(usize, 3)) };
    if (allow_concurrent_pair and action < 62) return .concurrent_pair;
    if (action < 76) return .{ .reopen_and_verify_from = walSimVerifyFrom(random, runtime_next_lsn) };
    if (action < 88 and model.len != 0) {
        const up_to_lsn = model[random.uintLessThanBiased(usize, model.len)].lsn;
        return .{ .truncate_and_verify_from = .{
            .up_to_lsn = up_to_lsn,
            .from_lsn = walSimVerifyFrom(random, runtime_next_lsn),
        } };
    }
    return .{ .verify_from = walSimVerifyFrom(random, runtime_next_lsn) };
}

fn verifyWalSimState(
    allocator: Allocator,
    wal: *WAL,
    model: []const WalSimEntry,
    next_lsn: u64,
    from_lsn: u64,
) !void {
    try std.testing.expectEqual(walSimLastLsn(next_lsn), wal.lastLsn());

    const entries = try wal.iterateFrom(allocator, from_lsn);
    defer {
        for (entries) |entry| allocator.free(@constCast(entry.data));
        allocator.free(entries);
    }

    var expected_count: usize = 0;
    for (model) |entry| {
        if (entry.lsn >= from_lsn) expected_count += 1;
    }
    try std.testing.expectEqual(expected_count, entries.len);

    var actual_index: usize = 0;
    for (model) |entry| {
        if (entry.lsn < from_lsn) continue;
        try std.testing.expectEqual(entry.lsn, entries[actual_index].lsn);
        try std.testing.expectEqualStrings(entry.data, entries[actual_index].data);
        actual_index += 1;
    }
}

fn reopenWalSim(wal: *WAL, wal_open: *bool, path: [*:0]const u8, opts: WalOptions) !void {
    wal.close();
    wal_open.* = false;
    wal.* = try WAL.open(path, opts);
    wal_open.* = true;
}

fn abandonWalSimAfterModeledCrash(wal: *WAL, wal_open: *bool) void {
    if (!wal_open.*) return;
    wal.abandonAfterCrash();
    wal_open.* = false;
}

fn reopenWalSimAfterModeledCrash(wal: *WAL, wal_open: *bool, path: [*:0]const u8, opts: WalOptions) !void {
    abandonWalSimAfterModeledCrash(wal, wal_open);
    wal.* = try WAL.open(path, opts);
    wal_open.* = true;
}

const ConcurrentAppendWorker = struct {
    wal: *WAL,
    payload: []const u8,
    appends: usize = 1,
    result: u64 = 0,
    err: ?anyerror = null,

    fn run(self: *@This()) void {
        for (0..self.appends) |_| {
            self.result = self.wal.append(self.payload) catch |err| {
                self.err = err;
                return;
            };
        }
    }
};

/// Test workload ownership: no append starts until every worker has arrived.
/// If any launch fails, cancel the barrier waits and drain the admitted tasks
/// before returning, while the WAL and payloads are still alive.
fn runConcurrentAppends(io: std.Io, workers: []ConcurrentAppendWorker) !void {
    const Cohort = struct {
        remaining: std.atomic.Value(usize),
        ready: std.Io.Event = .unset,

        fn run(self: *@This(), task_io: std.Io, worker: *ConcurrentAppendWorker) void {
            if (self.remaining.fetchSub(1, .acq_rel) == 1) self.ready.set(task_io);
            self.ready.wait(task_io) catch return;
            worker.run();
        }
    };
    var cohort = Cohort{ .remaining = .init(workers.len) };
    var group: std.Io.Group = .init;
    defer group.cancel(io);
    for (workers) |*worker| try group.concurrent(io, Cohort.run, .{ &cohort, io, worker });
    try group.await(io);
}

test "wal concurrent append startup failure drains workers without writing" {
    for (0..3) |capacity| {
        var io_impl = std.Io.Threaded.init(std.testing.allocator, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(capacity),
        });
        defer io_impl.deinit();
        var buf: [256]u8 = undefined;
        const path = walTmpPath(&buf);
        defer cleanupWalDir(path);
        var wal = try WAL.open(path, .{});
        defer wal.close();
        var workers = [_]ConcurrentAppendWorker{
            .{ .wal = &wal, .payload = "alpha" },
            .{ .wal = &wal, .payload = "beta" },
            .{ .wal = &wal, .payload = "gamma" },
        };
        try std.testing.expectError(error.ConcurrencyUnavailable, runConcurrentAppends(io_impl.io(), &workers));
        try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());
        for (workers) |worker| {
            try std.testing.expectEqual(@as(u64, 0), worker.result);
            try std.testing.expect(worker.err == null);
        }
        // Reuse the same WAL and payloads after every partial startup point.
        try runConcurrentAppends(std.testing.io, &workers);
        try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());
        for (workers) |worker| {
            try std.testing.expect(worker.err == null);
            try std.testing.expect(worker.result > 0);
        }
    }
}

fn applyWalSimAction(
    allocator: Allocator,
    wal: *WAL,
    wal_open: *bool,
    path: [*:0]const u8,
    opts: WalOptions,
    case_label: []const u8,
    step: usize,
    model: *std.ArrayListUnmanaged(WalSimEntry),
    runtime_next_lsn: *u64,
    action: WalSimAction,
) !void {
    switch (action) {
        .append, .append_batch => try applyWalSimAppend(allocator, wal, case_label, step, action, model, runtime_next_lsn),
        .concurrent_pair => {
            const Worker = ConcurrentAppendWorker;

            try model.ensureUnusedCapacity(allocator, 2);
            const left_payload = try walSimPayload(allocator, case_label, step, 0);
            errdefer allocator.free(left_payload);
            const right_payload = try walSimPayload(allocator, case_label, step, 1);
            errdefer allocator.free(right_payload);

            var workers = [_]Worker{
                .{ .wal = wal, .payload = left_payload },
                .{ .wal = wal, .payload = right_payload },
            };
            try runConcurrentAppends(std.testing.io, &workers);
            const left = workers[0];
            const right = workers[1];

            if (left.err) |err| return err;
            if (right.err) |err| return err;

            try std.testing.expectEqual(runtime_next_lsn.*, @min(left.result, right.result));
            try std.testing.expectEqual(runtime_next_lsn.* + 1, @max(left.result, right.result));
            if (left.result < right.result) {
                model.appendAssumeCapacity(.{ .lsn = left.result, .data = left_payload });
                model.appendAssumeCapacity(.{ .lsn = right.result, .data = right_payload });
            } else {
                model.appendAssumeCapacity(.{ .lsn = right.result, .data = right_payload });
                model.appendAssumeCapacity(.{ .lsn = left.result, .data = left_payload });
            }
            runtime_next_lsn.* += 2;
        },
        .reopen_and_verify_from => |from_lsn| {
            try reopenWalSim(wal, wal_open, path, opts);
            try verifyWalSimState(allocator, wal, model.items, runtime_next_lsn.*, from_lsn);
        },
        .truncate_and_verify_from => |payload| {
            if (payload.up_to_lsn > 0) {
                try wal.truncate(payload.up_to_lsn);
                truncateWalSimModel(allocator, model, payload.up_to_lsn);
            }
            try verifyWalSimState(allocator, wal, model.items, runtime_next_lsn.*, payload.from_lsn);
        },
        .verify_from => |from_lsn| {
            try verifyWalSimState(allocator, wal, model.items, runtime_next_lsn.*, from_lsn);
        },
    }
}

fn replayWalSimActionsAtPath(
    allocator: Allocator,
    path: [*:0]const u8,
    opts: WalOptions,
    case_label: []const u8,
    actions: []const WalSimAction,
    starting_step: usize,
) !WalReplaySummary {
    var wal = try WAL.open(path, opts);
    var wal_open = true;
    defer if (wal_open) wal.close();

    var model: std.ArrayListUnmanaged(WalSimEntry) = .empty;
    defer deinitWalSimModel(allocator, &model);

    var runtime_next_lsn: u64 = 1;
    for (actions, 0..) |action, step| {
        try applyWalSimAction(
            allocator,
            &wal,
            &wal_open,
            path,
            opts,
            case_label,
            starting_step + step,
            &model,
            &runtime_next_lsn,
            action,
        );
    }

    try reopenWalSim(&wal, &wal_open, path, opts);
    try verifyWalSimState(allocator, &wal, model.items, runtime_next_lsn, 1);
    return .{
        .visible_entries = model.items.len,
        .last_lsn = walSimLastLsn(runtime_next_lsn),
    };
}

fn replayWalSimActions(
    allocator: Allocator,
    opts: WalOptions,
    case_label: []const u8,
    actions: []const WalSimAction,
) !WalReplaySummary {
    var path_buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&path_buf, case_label);
    defer cleanupWalDir(path);
    return try replayWalSimActionsAtPath(allocator, path, opts, case_label, actions, 0);
}

fn replayModeledWalSimActions(
    allocator: Allocator,
    case_label: []const u8,
    actions: []const WalSimAction,
) !WalReplaySummary {
    var runtime = storage_sim.Runtime.init(allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-replay";
    return try replayWalSimActionsAtPath(
        allocator,
        path,
        .{
            .backend = .lsm,
            .storage = device_model.storage(),
            .clock = runtime.clock(),
            .commit_scheduler = runtime.completionScheduler(),
            .group_commit_window_ns = 1 * std.time.ns_per_ms,
            .model_commit_backend_completions = true,
        },
        case_label,
        actions,
        0,
    );
}

fn applyWalSimAppend(
    allocator: Allocator,
    wal: *WAL,
    case_label: []const u8,
    step: usize,
    action: WalSimAction,
    model: *std.ArrayListUnmanaged(WalSimEntry),
    runtime_next_lsn: *u64,
) !void {
    switch (action) {
        .append => {
            try model.ensureUnusedCapacity(allocator, 1);
            const payload = try walSimPayload(allocator, case_label, step, 0);
            errdefer allocator.free(payload);
            const lsn = try wal.append(payload);
            try std.testing.expectEqual(runtime_next_lsn.*, lsn);
            model.appendAssumeCapacity(.{ .lsn = lsn, .data = payload });
            runtime_next_lsn.* += 1;
        },
        .append_batch => |count| {
            if (count == 0 or count > wal_sim_fixture.max_batch) return error.InvalidFixture;
            try model.ensureUnusedCapacity(allocator, count);
            var payloads: [wal_sim_fixture.max_batch][]u8 = undefined;
            var batch: [wal_sim_fixture.max_batch][]const u8 = undefined;
            var made: usize = 0;
            errdefer {
                for (payloads[0..made]) |payload| allocator.free(payload);
            }
            while (made < count) : (made += 1) {
                payloads[made] = try walSimPayload(allocator, case_label, step, made);
                batch[made] = payloads[made];
            }

            const result = try wal.appendBatch(batch[0..count]);
            try std.testing.expectEqual(runtime_next_lsn.*, result.first_lsn);
            try std.testing.expectEqual(@as(usize, count), result.count);
            for (payloads[0..count], 0..) |payload, idx| {
                model.appendAssumeCapacity(.{ .lsn = result.lsnAt(idx), .data = payload });
            }
            runtime_next_lsn.* += count;
        },
        else => return error.InvalidFixture,
    }
}

fn expectPublicWalCrashActionSyncFailure(
    allocator: Allocator,
    wal: *WAL,
    case_label: []const u8,
    step: usize,
    action: WalSimAction,
) !void {
    switch (action) {
        .append => {
            const payload = try walSimPayload(allocator, case_label, step, 0);
            defer allocator.free(payload);
            if (wal.append(payload)) |_| return error.ExpectedSyncFailure else |_| return;
        },
        .append_batch => |count| {
            if (count > 4) return error.InvalidFixture;
            var payloads: [4][]u8 = undefined;
            var batch: [4][]const u8 = undefined;
            var made: usize = 0;
            defer {
                for (payloads[0..made]) |payload| allocator.free(payload);
            }
            while (made < count) : (made += 1) {
                payloads[made] = try walSimPayload(allocator, case_label, step, made);
                batch[made] = payloads[made];
            }
            if (wal.appendBatch(batch[0..count])) |_| return error.ExpectedSyncFailure else |_| return;
        },
        else => return error.InvalidFixture,
    }
}

fn replayModeledWalCrashAfterAck(
    allocator: Allocator,
    case_label: []const u8,
    prelude_actions: []const WalSimAction,
    crash_action: WalSimAction,
) !void {
    var runtime = storage_sim.Runtime.init(allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-crash-after-ack";
    const opts = WalOptions{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .group_commit_window_ns = 1 * std.time.ns_per_ms,
        .model_commit_backend_completions = true,
    };

    var wal = try WAL.open(path, opts);
    var wal_open = true;
    var model: std.ArrayListUnmanaged(WalSimEntry) = .empty;
    defer deinitWalSimModel(allocator, &model);

    var runtime_next_lsn: u64 = 1;
    for (prelude_actions, 0..) |action, step| {
        try applyWalSimAction(
            allocator,
            &wal,
            &wal_open,
            path,
            opts,
            case_label,
            step,
            &model,
            &runtime_next_lsn,
            action,
        );
    }

    try applyWalSimAppend(
        allocator,
        &wal,
        case_label,
        prelude_actions.len,
        crash_action,
        &model,
        &runtime_next_lsn,
    );
    try device_model.device().crash();
    abandonWalSimAfterModeledCrash(&wal, &wal_open);

    var reopened = try WAL.open(path, opts);
    defer reopened.close();
    try verifyWalSimState(allocator, &reopened, model.items, runtime_next_lsn, 1);
}

fn replayModeledWalCrashFixture(
    allocator: Allocator,
    fixture: wal_sim_fixture.ReplayFixture,
) !WalCrashOutcome {
    var runtime = storage_sim.Runtime.init(allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-crash-fixture";
    const opts = modeledWalOptionsFromFixtureOptions(fixture.opts, &device_model, &runtime);
    const case_label = fixture.case_label orelse fixture.label orelse "wal-modeled-crash";
    const phase = fixture.phase orelse return error.InvalidFixture;
    const crash_action = fixture.crash_action orelse return error.InvalidFixture;

    var wal = try WAL.open(path, opts);
    var wal_open = true;
    var model: std.ArrayListUnmanaged(WalSimEntry) = .empty;
    defer deinitWalSimModel(allocator, &model);

    var runtime_next_lsn: u64 = 1;
    for (fixture.prelude_actions, 0..) |action, step| {
        try applyWalSimAction(
            allocator,
            &wal,
            &wal_open,
            path,
            opts,
            case_label,
            step,
            &model,
            &runtime_next_lsn,
            action,
        );
    }

    const outcome: WalCrashOutcome = switch (phase) {
        .before_data_sync, .after_data_sync_before_meta => blk: {
            device_model.injectSyncFailure();
            try expectPublicWalCrashActionSyncFailure(
                allocator,
                &wal,
                case_label,
                fixture.prelude_actions.len,
                crash_action,
            );
            break :blk .previous;
        },
        .after_meta_write_before_meta_sync, .fully_published => blk: {
            try applyWalSimAppend(
                allocator,
                &wal,
                case_label,
                fixture.prelude_actions.len,
                crash_action,
                &model,
                &runtime_next_lsn,
            );
            break :blk if (phase == .fully_published) .committed else .previous_or_committed;
        },
    };

    try device_model.device().crash();
    abandonWalSimAfterModeledCrash(&wal, &wal_open);

    var reopened = try WAL.open(path, opts);
    defer reopened.close();
    try verifyWalSimState(allocator, &reopened, model.items, runtime_next_lsn, 1);
    return outcome;
}

fn walReplayArtifactPath(buf: []u8, suffix: []const u8) []const u8 {
    const base = "/tmp/antfly-wal-replay-";
    const ts = nowNs();
    const nonce = nextWalTmpNonce();
    return std.fmt.bufPrint(buf, "{s}{d}-{d}-{s}.fixture", .{ base, ts, nonce, suffix }) catch unreachable;
}

fn writeWalReplayFixtureArtifact(
    allocator: Allocator,
    opts: WalOptions,
    case_label: []const u8,
    seed: u64,
    expectation_note: []const u8,
    summary: WalReplaySummary,
    actions: []const WalSimAction,
) !?[]u8 {
    var path_buf: [256]u8 = undefined;
    const artifact_path = walReplayArtifactPath(&path_buf, case_label);
    const path = try allocator.dupe(u8, artifact_path);
    errdefer allocator.free(path);

    const normalized = try wal_sim_fixture.renderReplayArtifact(
        allocator,
        fixtureOptionsFromWalOptions(opts),
        case_label,
        seed,
        expectation_note,
        summary.visible_entries,
        summary.last_lsn,
        actions,
    );
    defer allocator.free(normalized);

    try sim_fixture.writeArtifact(std.testing.io, .cwd(), path, normalized, false);
    return path;
}

fn reportReducedWalSchedule(
    allocator: Allocator,
    opts: WalOptions,
    case_label: []const u8,
    seed: u64,
    actions: []const WalSimAction,
) !void {
    const Replayer = struct {
        allocator: Allocator,
        opts: WalOptions,
        case_label: []const u8,

        pub fn replay(self: @This(), candidate: []const WalSimAction) !void {
            _ = try replayWalSimActions(self.allocator, self.opts, self.case_label, candidate);
        }
    };

    const reduced = try sim_fixture.reduceFailingSequence(
        WalSimAction,
        allocator,
        actions,
        Replayer{
            .allocator = allocator,
            .opts = opts,
            .case_label = case_label,
        },
    );
    defer allocator.free(reduced);

    const summary = expectedWalSummary(reduced);
    const artifact_path = writeWalReplayFixtureArtifact(
        allocator,
        opts,
        case_label,
        seed,
        "expected WAL state to survive replayed reopen and truncate schedules",
        summary,
        reduced,
    ) catch |err| blk: {
        std.debug.print("failed to write WAL replay artifact for {s}: {s}\n", .{ case_label, @errorName(err) });
        break :blk null;
    };
    defer if (artifact_path) |path| allocator.free(path);

    std.debug.print("reduced failing WAL schedule ({d} actions):\n", .{reduced.len});
    if (artifact_path) |path| std.debug.print("replay fixture: {s}\n", .{path});
}

fn fixtureOptionsFromWalOptions(opts: WalOptions) wal_sim_fixture.Options {
    return .{
        .no_sync = opts.no_sync,
        .commit_backend = switch (opts.commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
        .group_commit_window_ns = opts.group_commit_window_ns,
        .group_commit_max_requests = opts.group_commit_max_requests,
    };
}

fn walOptionsFromFixtureOptions(opts: wal_sim_fixture.Options) WalOptions {
    return .{
        .no_sync = opts.no_sync,
        .commit_backend = switch (opts.commit_backend) {
            .sync => .sync,
            .worker_thread => .worker_thread,
            .async_io => .async_io,
            .adaptive => .adaptive,
        },
        .group_commit_window_ns = opts.group_commit_window_ns,
        .group_commit_max_requests = opts.group_commit_max_requests,
    };
}

fn modeledWalOptionsFromFixtureOptions(
    opts: wal_sim_fixture.Options,
    device_model: *storage_sim.ModeledDevice,
    runtime: *storage_sim.Runtime,
) WalOptions {
    var wal_opts = walOptionsFromFixtureOptions(opts);
    wal_opts.backend = .lsm;
    wal_opts.storage = device_model.storage();
    wal_opts.clock = runtime.clock();
    wal_opts.commit_scheduler = runtime.completionScheduler();
    wal_opts.model_commit_backend_completions = true;
    return wal_opts;
}

fn expectWalReplaySummary(
    fixture_name: []const u8,
    opts: wal_sim_fixture.Options,
    summary: WalReplaySummary,
) !void {
    if (opts.expected_visible_entries) |expected| {
        try sim_fixture.expectFieldEqual(
            fixture_name,
            "expected_visible_entries",
            expected,
            summary.visible_entries,
        );
    }
    if (opts.expected_last_lsn) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_last_lsn", expected, summary.last_lsn);
    }
}

fn expectWalCrashOutcome(
    fixture_name: []const u8,
    opts: wal_sim_fixture.Options,
    outcome: WalCrashOutcome,
) !void {
    if (opts.expected_outcome) |expected| {
        try sim_fixture.expectFieldEqual(fixture_name, "expected_outcome", expected, outcome);
    }
}

fn replayWalFixtureFile(allocator: Allocator, name: []const u8) !void {
    const path = try std.fmt.allocPrint(allocator, "pkg/antfly-embedded/src/storage/wal_sim_fixtures/{s}", .{name});
    defer allocator.free(path);

    const contents = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(64 * 1024));
    defer allocator.free(contents);

    var fixture = try wal_sim_fixture.parseFixture(allocator, contents);
    defer fixture.deinit(allocator);

    switch (fixture.mode) {
        .replay => {
            const summary = try replayWalSimActions(
                allocator,
                walOptionsFromFixtureOptions(fixture.opts),
                fixture.case_label orelse fixture.label orelse "wal-replay",
                fixture.actions,
            );
            try expectWalReplaySummary(fixture.case_label orelse fixture.label orelse name, fixture.opts, summary);
        },
        .crash => try replayModeledWalFixtureFile(allocator, name),
    }
}

fn replayModeledWalFixtureFile(allocator: Allocator, name: []const u8) !void {
    const path = try std.fmt.allocPrint(allocator, "pkg/antfly-embedded/src/storage/wal_sim_fixtures/{s}", .{name});
    defer allocator.free(path);

    const contents = try std.Io.Dir.cwd().readFileAlloc(std.testing.io, path, allocator, .limited(64 * 1024));
    defer allocator.free(contents);

    var fixture = try wal_sim_fixture.parseFixture(allocator, contents);
    defer fixture.deinit(allocator);

    switch (fixture.mode) {
        .replay => {
            var runtime = storage_sim.Runtime.init(allocator);
            defer runtime.deinit();
            var device_model = storage_sim.ModeledDevice.init(allocator);
            defer device_model.deinit();

            const wal_path: [*:0]const u8 = "/wal-modeled-fixture";
            const summary = try replayWalSimActionsAtPath(
                allocator,
                wal_path,
                modeledWalOptionsFromFixtureOptions(fixture.opts, &device_model, &runtime),
                fixture.case_label orelse fixture.label orelse "wal-modeled-replay",
                fixture.actions,
                0,
            );
            try expectWalReplaySummary(fixture.case_label orelse fixture.label orelse name, fixture.opts, summary);
        },
        .crash => {
            const outcome = try replayModeledWalCrashFixture(allocator, fixture);
            try expectWalCrashOutcome(fixture.case_label orelse fixture.label orelse name, fixture.opts, outcome);
        },
    }
}

fn runWalReplayFixtures(allocator: Allocator) !void {
    var fixtures_dir = std.Io.Dir.cwd().openDir(std.testing.io, "pkg/antfly-embedded/src/storage/wal_sim_fixtures", .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer fixtures_dir.close(std.testing.io);

    var fixture_names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (fixture_names.items) |name| allocator.free(name);
        fixture_names.deinit(allocator);
    }

    var walker = try fixtures_dir.walk(allocator);
    defer walker.deinit();

    while (try walker.next(std.testing.io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.path, ".fixture")) continue;
        try fixture_names.append(allocator, try allocator.dupe(u8, entry.path));
    }

    stable_sort.sort([]u8, fixture_names.items, {}, struct {
        fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);

    for (fixture_names.items) |name| {
        try replayWalFixtureFile(allocator, name);
    }
}

fn runModeledWalReplayFixtures(allocator: Allocator) !void {
    var fixtures_dir = std.Io.Dir.cwd().openDir(std.testing.io, "pkg/antfly-embedded/src/storage/wal_sim_fixtures/replay", .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer fixtures_dir.close(std.testing.io);

    var fixture_names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (fixture_names.items) |name| allocator.free(name);
        fixture_names.deinit(allocator);
    }

    var walker = try fixtures_dir.walk(allocator);
    defer walker.deinit();

    while (try walker.next(std.testing.io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.path, ".fixture")) continue;
        try fixture_names.append(allocator, try std.fmt.allocPrint(allocator, "replay/{s}", .{entry.path}));
    }

    stable_sort.sort([]u8, fixture_names.items, {}, struct {
        fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);

    for (fixture_names.items) |name| {
        try replayModeledWalFixtureFile(allocator, name);
    }
}

fn runModeledWalCrashFixtures(allocator: Allocator) !void {
    var fixtures_dir = std.Io.Dir.cwd().openDir(std.testing.io, "pkg/antfly-embedded/src/storage/wal_sim_fixtures/crash", .{ .iterate = true }) catch |err| switch (err) {
        error.FileNotFound => return,
        else => return err,
    };
    defer fixtures_dir.close(std.testing.io);

    var fixture_names: std.ArrayListUnmanaged([]u8) = .empty;
    defer {
        for (fixture_names.items) |name| allocator.free(name);
        fixture_names.deinit(allocator);
    }

    var walker = try fixtures_dir.walk(allocator);
    defer walker.deinit();

    while (try walker.next(std.testing.io)) |entry| {
        if (entry.kind != .file) continue;
        if (!std.mem.endsWith(u8, entry.path, ".fixture")) continue;
        try fixture_names.append(allocator, try std.fmt.allocPrint(allocator, "crash/{s}", .{entry.path}));
    }

    stable_sort.sort([]u8, fixture_names.items, {}, struct {
        fn lessThan(_: void, lhs: []u8, rhs: []u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);

    for (fixture_names.items) |name| {
        try replayModeledWalFixtureFile(allocator, name);
    }
}

fn runWalSimCase(allocator: Allocator, case: WalSimCase) !void {
    var prng = std.Random.DefaultPrng.init(case.seed);
    const random = prng.random();
    var schedule: std.ArrayListUnmanaged(WalSimAction) = .empty;
    defer schedule.deinit(allocator);

    var simulated_model: std.ArrayListUnmanaged(WalSimEntry) = .empty;
    defer deinitWalSimModel(allocator, &simulated_model);
    var simulated_runtime_next_lsn: u64 = 1;

    var path_buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&path_buf, case.label);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, case.opts);
    var wal_open = true;
    defer if (wal_open) wal.close();
    for (0..case.steps) |step| {
        const action = nextWalSimAction(random, simulated_model.items, simulated_runtime_next_lsn, case.allow_concurrent_pair);
        try schedule.append(allocator, action);

        applyWalSimAction(
            allocator,
            &wal,
            &wal_open,
            path,
            case.opts,
            case.label,
            step,
            &simulated_model,
            &simulated_runtime_next_lsn,
            action,
        ) catch |err| {
            reportReducedWalSchedule(allocator, case.opts, case.label, case.seed, schedule.items) catch {};
            return err;
        };
    }

    try reopenWalSim(&wal, &wal_open, path, case.opts);
    verifyWalSimState(allocator, &wal, simulated_model.items, simulated_runtime_next_lsn, 1) catch |err| {
        reportReducedWalSchedule(allocator, case.opts, case.label, case.seed, schedule.items) catch {};
        return err;
    };
}

fn runModeledWalSimCase(
    allocator: Allocator,
    label: []const u8,
    seed: u64,
    steps: usize,
) !void {
    var runtime = storage_sim.Runtime.init(allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(allocator);
    defer device_model.deinit();

    var path_buf: [256]u8 = undefined;
    const path_slice = try std.fmt.bufPrint(&path_buf, "/wal-modeled-vopr-{s}\x00", .{label});
    const path: [*:0]const u8 = @ptrCast(path_slice.ptr);
    const opts = WalOptions{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .group_commit_window_ns = 1 * std.time.ns_per_ms,
        .model_commit_backend_completions = true,
    };

    var prng = std.Random.DefaultPrng.init(seed);
    const random = prng.random();
    var schedule: std.ArrayListUnmanaged(WalSimAction) = .empty;
    defer schedule.deinit(allocator);

    var model: std.ArrayListUnmanaged(WalSimEntry) = .empty;
    defer deinitWalSimModel(allocator, &model);
    var runtime_next_lsn: u64 = 1;

    var wal = try WAL.open(path, opts);
    var wal_open = true;
    defer if (wal_open) wal.close();

    for (0..steps) |step| {
        const action = nextWalSimAction(random, model.items, runtime_next_lsn, false);
        try schedule.append(allocator, action);
        applyWalSimAction(
            allocator,
            &wal,
            &wal_open,
            path,
            opts,
            label,
            step,
            &model,
            &runtime_next_lsn,
            action,
        ) catch |err| {
            std.debug.print("modeled WAL VOPR failed label={s} seed={d} step={d} actions={d}\n", .{
                label,
                seed,
                step,
                schedule.items.len,
            });
            return err;
        };
    }

    try device_model.device().crash();
    try reopenWalSimAfterModeledCrash(&wal, &wal_open, path, opts);
    try verifyWalSimState(allocator, &wal, model.items, runtime_next_lsn, 1);
}

fn runWalSoak(allocator: Allocator) !void {
    const sim_cases = [_]WalSimCase{
        .{ .label = "soak-adaptive-a", .opts = .{}, .seed = 0xA17F_A001, .steps = 120 },
        .{ .label = "soak-adaptive-b", .opts = .{}, .seed = 0xA17F_A002, .steps = 120 },
        .{
            .label = "soak-async-io-grouped",
            .opts = .{
                .commit_backend = .async_io,
                .group_commit_window_ns = 2 * std.time.ns_per_ms,
            },
            .seed = 0xA17F_A003,
            .steps = 96,
            .allow_concurrent_pair = true,
        },
    };
    for (sim_cases) |case| {
        try runWalSimCase(allocator, case);
    }
}

test "wal retained LSM objects use a suballocating process allocator" {
    if (comptime !builtin.link_libc and builtin.single_threaded) return error.SkipZigTest;
    var wal = try WAL.open("/wal-allocator", .{ .backend = .lsm_memory });
    defer wal.close();
    // Check the actual owner, not a temporary allocation used to open it.
    const backend = wal.store_owner.lsm.backend;
    try std.testing.expect(backend.allocator.vtable != std.heap.page_allocator.vtable);
}

test "wal defaults to adaptive commit backend" {
    const opts = WalOptions{};
    try std.testing.expectEqual(CommitBackend.adaptive, opts.commit_backend);
}

test "wal sim workload survives reopen cycles across commit backends" {
    const allocator = std.testing.allocator;
    const cases = [_]WalSimCase{
        .{ .label = "adaptive", .opts = .{}, .seed = 0xA17F_1001, .steps = 40 },
        .{ .label = "worker-thread", .opts = .{ .commit_backend = .worker_thread }, .seed = 0xA17F_1002, .steps = 40 },
        .{ .label = "async-io", .opts = .{ .commit_backend = .async_io }, .seed = 0xA17F_1003, .steps = 40 },
        .{
            .label = "async-io-grouped",
            .opts = .{
                .commit_backend = .async_io,
                .group_commit_window_ns = 2 * std.time.ns_per_ms,
            },
            .seed = 0xA17F_1004,
            .steps = 32,
            .allow_concurrent_pair = true,
        },
    };

    for (cases) |case| {
        try runWalSimCase(allocator, case);
    }
}

test "wal group commit uses injected virtual clock" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{
        .backend = .lsm_memory,
        .clock = runtime.clock(),
        .group_commit_window_ns = 2 * std.time.ns_per_ms,
    });
    defer wal.close();

    const lsn = try wal.append("virtual-time");
    try std.testing.expectEqual(@as(u64, 1), lsn);
    try std.testing.expectEqual(@as(u64, 2 * std.time.ns_per_ms), runtime.clock().nowNs());

    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 2 * std.time.ns_per_ms), stats.total_coalesce_ns);
    try std.testing.expectEqual(@as(u64, 2 * std.time.ns_per_ms), stats.total_wait_ns);
}

test "wal can reopen on modeled storage device" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-storage";
    const opts = WalOptions{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .group_commit_window_ns = 1 * std.time.ns_per_ms,
        .model_commit_backend_completions = true,
    };

    {
        var wal = try WAL.open(path, opts);
        defer wal.close();

        try std.testing.expectEqual(@as(u64, 1), try wal.append("alpha"));
        const batch = try wal.appendBatch(&.{ "beta", "gamma" });
        try std.testing.expectEqual(@as(u64, 2), batch.first_lsn);
        try std.testing.expectEqual(@as(usize, 2), batch.count);
    }

    {
        var wal = try WAL.open(path, opts);
        defer wal.close();

        try std.testing.expectEqual(@as(u64, 4), wal.nextLsn());
        const entries = try wal.iterateFrom(std.testing.allocator, 1);
        defer {
            for (entries) |entry| std.testing.allocator.free(entry.data);
            std.testing.allocator.free(entries);
        }
        try std.testing.expectEqual(@as(usize, 3), entries.len);
        try std.testing.expectEqual(@as(u64, 1), entries[0].lsn);
        try std.testing.expectEqualStrings("alpha", entries[0].data);
        try std.testing.expectEqual(@as(u64, 2), entries[1].lsn);
        try std.testing.expectEqualStrings("beta", entries[1].data);
        try std.testing.expectEqual(@as(u64, 3), entries[2].lsn);
        try std.testing.expectEqualStrings("gamma", entries[2].data);
    }
}

test "wal modeled storage survives crash before close after acknowledged append" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-crash-before-close";
    const opts = WalOptions{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .model_commit_backend_completions = true,
    };

    var crashed_wal = try WAL.open(path, opts);
    try std.testing.expectEqual(@as(u64, 1), try crashed_wal.append("committed-before-crash"));
    try device_model.device().crash();
    crashed_wal.abandonAfterCrash();

    var reopened = try WAL.open(path, opts);
    defer reopened.close();

    try std.testing.expectEqual(@as(u64, 2), reopened.nextLsn());
    const entries = try reopened.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].lsn);
    try std.testing.expectEqualStrings("committed-before-crash", entries[0].data);
}

test "wal modeled power loss preserves compacted payloads, cursor and retry identities together" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();
    var device = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device.deinit();
    const path = "/wal-compacted-power-loss";
    const options: WalOptions = .{
        .storage = device.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .model_commit_backend_completions = true,
    };
    const count = 96;
    {
        var wal = try WAL.open(path, options);
        defer wal.abandonAfterCrash();
        for (1..count + 1) |lsn| {
            const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
            const ack = try wal.appendIdempotent(&key, &key, &key);
            try std.testing.expect(ack.appended);
            try std.testing.expectEqual(lsn, ack.lsn);
        }
        try std.testing.expect(wal.store_owner.lsm.backend.snapshotWriteStats().compactions > 0);
        try wal.truncate(count / 2);
        device.injectSyncFailure();
        try std.testing.expectError(error.InjectedSyncFault, wal.appendIdempotent("last", "digest", "pending"));
        try device.device().crash();
    }

    // The failed sync may have published its entire transaction or none
    // of it. Check the physical payload before resolving the original key.
    {
        var wal = try WAL.open(path, options);
        defer wal.abandonAfterCrash();
        const pending = try wal.readAt(std.testing.allocator, count + 1);
        if (pending) |entry| {
            defer std.testing.allocator.free(entry.data);
            try std.testing.expectEqualStrings("pending", entry.data);
        }
        try std.testing.expectEqual(@as(u64, count + 1) + @intFromBool(pending != null), wal.nextLsn());
        const result = try wal.appendIdempotent("last", "digest", "pending");
        try std.testing.expectEqual(pending == null, result.appended);
        try std.testing.expectEqual(count + 1, result.lsn);
        try device.device().crash();
    }
    var recovered = try WAL.open(path, options);
    defer recovered.close();
    for (1..count + 1) |lsn| {
        const key = std.mem.toBytes(std.mem.nativeToBig(u64, lsn));
        const retry = try recovered.appendIdempotent(&key, &key, &key);
        try std.testing.expect(!retry.appended);
        try std.testing.expectEqual(lsn, retry.lsn);
        const entry = try recovered.readAt(std.testing.allocator, lsn);
        if (entry) |item| {
            defer std.testing.allocator.free(item.data);
            try std.testing.expectEqualSlices(u8, &key, item.data);
        }
        try std.testing.expectEqual(lsn > count / 2, entry != null);
    }
    const last = try recovered.appendIdempotent("last", "digest", "pending");
    try std.testing.expect(!last.appended);
    try std.testing.expectEqual(count + 1, last.lsn);
    try std.testing.expectEqual(count + 2, recovered.nextLsn());
    const entry = (try recovered.readAt(std.testing.allocator, last.lsn)).?;
    defer std.testing.allocator.free(entry.data);
    try std.testing.expectEqualStrings("pending", entry.data);
}

test "wal modeled storage preserves acknowledged append across segment rotation crash" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();

    const path: [*:0]const u8 = "/wal-modeled-rotation-crash";
    const opts = WalOptions{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .model_commit_backend_completions = true,
        .lsm_options = .{ .wal_segment_bytes = 32 },
    };

    var crashed_wal = try WAL.open(path, opts);
    try std.testing.expectEqual(@as(u64, 1), try crashed_wal.append("first-segment-record"));
    try std.testing.expectEqual(@as(u64, 2), try crashed_wal.append("rotated-segment-record"));
    try std.testing.expect((try device_model.fileSize("/wal-modeled-rotation-crash/wal/00000000000000000002.log")) > 0);

    try device_model.device().crash();
    crashed_wal.abandonAfterCrash();

    var reopened = try WAL.open(path, opts);
    defer reopened.close();
    try std.testing.expectEqual(@as(u64, 3), reopened.nextLsn());

    const entries = try reopened.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqualStrings("first-segment-record", entries[0].data);
    try std.testing.expectEqualStrings("rotated-segment-record", entries[1].data);
}

test "wal backend commit refusal releases the group writer for the next append" {
    var device = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device.deinit();
    var wal = try WAL.open("/wal-group-refusal", .{
        .backend = .lsm,
        .storage = device.storage(),
        .lsm_options = .{ .wal_hard_limit_bytes = 1024 },
    });
    defer wal.close();
    const oversized: [2048]u8 = @splat(0x61);
    try std.testing.expectError(error.WalRecordTooLarge, wal.append(&oversized));
    try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());
    try std.testing.expectEqual(@as(u64, 1), try wal.append("retry"));
}

test "wal truncate drains admitted appends before later writers enter" {
    const Gate = struct {
        writing: std.Io.Event = .unset,
        release: std.Io.Event = .unset,

        fn wait(ctx: ?*anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.writing.set(std.testing.io);
            self.release.waitUncancelable(std.testing.io);
        }

        fn waitForTruncate(wal: *WAL) !void {
            const io = std.testing.io;
            const start = std.Io.Timestamp.now(io, .awake);
            while (start.durationTo(std.Io.Timestamp.now(io, .awake)).toSeconds() < 3) {
                wal.mutex.lockUncancelable(wal.sync_io);
                const waiting = wal.exclusive_waiters != 0;
                wal.mutex.unlock(wal.sync_io);
                if (waiting) return;
                try io.sleep(.fromMilliseconds(1), .awake);
            }
            return error.Timeout;
        }
    };
    const io = std.testing.io;
    var gate = Gate{};
    var wal = try WAL.open("/wal-exclusive-drain", .{
        .backend = .lsm_memory,
        .artificial_sync_delay_ns = 1,
        .commit_scheduler = .{ .ctx = &gate, .wait_ns_fn = Gate.wait },
    });
    defer wal.close();
    var first = try io.concurrent(WAL.append, .{ &wal, "first" });
    defer {
        gate.release.set(io);
        _ = first.await(io) catch {};
    }
    try gate.writing.waitTimeout(io, .{ .duration = .{ .clock = .awake, .raw = .fromSeconds(3) } });
    var trim = try io.concurrent(WAL.truncate, .{ &wal, 2 });
    defer {
        gate.release.set(io);
        _ = trim.await(io) catch {};
    }
    try Gate.waitForTruncate(&wal);
    var second = try io.concurrent(WAL.append, .{ &wal, "second" });
    gate.release.set(io);
    try std.testing.expectEqual(@as(u64, 2), try second.await(io));
    try trim.await(io);
    try std.testing.expectEqual(@as(u64, 1), try first.await(io));
    try std.testing.expect(try wal.readAt(std.testing.allocator, 1) == null);
    const retained = (try wal.readAt(std.testing.allocator, 2)) orelse return error.MissingEntry;
    defer std.testing.allocator.free(retained.data);
    try std.testing.expectEqualStrings("second", retained.data);
}

test "wal group failure belongs to its queued requests and leaves the coordinator context alone" {
    var device = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device.deinit();
    var wal = try WAL.open("/wal-group-uncertain", .{ .backend = .lsm, .storage = device.storage() });
    defer wal.close();
    var first: AppendRequest = .{ .entries = &.{"first"} };
    var second: AppendRequest = .{ .entries = &.{"second"} };
    wal.enqueueAppendRequestLocked(&first);
    wal.enqueueAppendRequestLocked(&second);
    wal.coordinator_active = true;
    var unrelated: backend_types.CommitProgress = .{};
    backend_types.commit_progress = &unrelated;
    defer backend_types.commit_progress = null;
    device.injectSyncFailure();
    wal.driveAppendCoordinator();
    for ([_]*AppendRequest{ &first, &second }) |request| {
        try std.testing.expectEqual(error.InjectedSyncFault, request.err.?);
        try std.testing.expect(request.done and request.maybe_applied);
    }
    try std.testing.expect(!unrelated.maybe_applied);
}

test "wal lsm sync boundary failures recover a valid acknowledged prefix" {
    const sync_failure_needles = [_][]const u8{
        "/wal/00000000000000000001.log",
        "/wal/index",
    };

    for (sync_failure_needles, 0..) |needle, case_index| {
        var runtime = storage_sim.Runtime.init(std.testing.allocator);
        defer runtime.deinit();

        var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
        defer device_model.deinit();

        const path = try std.fmt.allocPrintSentinel(
            std.testing.allocator,
            "/wal-modeled-sync-failure-{d}",
            .{case_index},
            0,
        );
        defer std.testing.allocator.free(path);
        const opts = WalOptions{
            .backend = .lsm,
            .storage = device_model.storage(),
            .clock = runtime.clock(),
            .commit_scheduler = runtime.completionScheduler(),
            .lsm_options = .{
                // Index publication is segment-scoped, so force the index
                // boundary case through a real rotation.
                .wal_segment_bytes = if (case_index == 1) 32 else 64 * 1024 * 1024,
            },
        };

        var crashed_wal = try WAL.open(path, opts);
        try std.testing.expectEqual(@as(u64, 1), try crashed_wal.append("committed"));
        try device_model.injectSyncFailureForPathContains(needle);
        try std.testing.expectError(error.InjectedSyncFault, crashed_wal.append("uncertain"));
        try std.testing.expectError(error.CorruptWal, crashed_wal.append("before recovery"));
        try std.testing.expectError(error.CorruptWal, crashed_wal.truncateAfter(1));
        try device_model.device().crash();
        crashed_wal.abandonAfterCrash();

        var reopened = try WAL.open(path, opts);
        defer reopened.close();
        const entries = try reopened.iterateFrom(std.testing.allocator, 1);
        defer {
            for (entries) |entry| std.testing.allocator.free(entry.data);
            std.testing.allocator.free(entries);
        }
        // A failure may happen after the new record reached durable storage but
        // before the final durability boundary completed. Recovery may therefore
        // include the uncertain record, but it must never lose the previously
        // acknowledged prefix or expose anything other than that valid suffix.
        try std.testing.expect(entries.len == 1 or entries.len == 2);
        try std.testing.expectEqualStrings("committed", entries[0].data);
        if (entries.len == 2) {
            try std.testing.expectEqual(@as(u64, 2), entries[1].lsn);
            try std.testing.expectEqualStrings("uncertain", entries[1].data);
        }

        const recovered_lsn = try reopened.append("after-recovery");
        try std.testing.expectEqual(@as(u64, @intCast(entries.len + 1)), recovered_lsn);
    }
}

test "wal modeled replay runner uses virtual storage and time" {
    const actions = [_]WalSimAction{
        .append,
        .{ .append_batch = 2 },
        .{ .verify_from = 1 },
        .{ .reopen_and_verify_from = 2 },
        .{ .truncate_and_verify_from = .{ .up_to_lsn = 1, .from_lsn = 1 } },
        .append,
        .{ .reopen_and_verify_from = 1 },
    };

    const summary = try replayModeledWalSimActions(
        std.testing.allocator,
        "modeled-replay",
        &actions,
    );
    try std.testing.expectEqual(expectedWalSummary(&actions), summary);
    try std.testing.expectEqual(@as(usize, 3), summary.visible_entries);
    try std.testing.expectEqual(@as(u64, 4), summary.last_lsn);
}

test "wal modeled crash runner preserves acknowledged public append" {
    const prelude = [_]WalSimAction{
        .append,
        .{ .append_batch = 2 },
        .{ .reopen_and_verify_from = 1 },
    };

    try replayModeledWalCrashAfterAck(
        std.testing.allocator,
        "modeled-crash-after-ack",
        &prelude,
        .append,
    );
}

test "wal modeled VOPR campaign stays green" {
    try runModeledWalSimCase(std.testing.allocator, "seed-a", 0xA17F_5001, 24);
    try runModeledWalSimCase(std.testing.allocator, "seed-b", 0xA17F_5002, 24);
}

test "wal modeled replay fixtures stay green" {
    try runModeledWalReplayFixtures(std.testing.allocator);
}

test "wal modeled crash fixtures stay green" {
    try runModeledWalCrashFixtures(std.testing.allocator);
}

test "wal modeled commit backend completion uses scheduled virtual time" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();
    var side_effect = struct {
        count: u32 = 0,

        fn mark(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
        }
    }{};
    try runtime.schedule(25 * std.time.ns_per_us, &side_effect, @TypeOf(side_effect).mark);

    const path: [*:0]const u8 = "/wal-modeled-commit-backend";
    var wal = try WAL.open(path, .{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .commit_backend = .async_io,
        .model_commit_backend_completions = true,
    });
    defer wal.close();

    try std.testing.expectEqual(@as(u64, 1), try wal.append("async-modeled"));
    try std.testing.expectEqual(@as(u64, 50 * std.time.ns_per_us), runtime.clock().nowNs());
    try std.testing.expectEqual(@as(u32, 1), side_effect.count);

    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 50 * std.time.ns_per_us), stats.total_commit_ns);
}

test "wal modeled storage commit delay uses injected virtual clock" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();
    var side_effect = struct {
        count: u32 = 0,

        fn mark(ptr: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.count += 1;
        }
    }{};
    try runtime.schedule(1 * std.time.ns_per_ms, &side_effect, @TypeOf(side_effect).mark);

    const path: [*:0]const u8 = "/wal-modeled-commit-delay";
    var wal = try WAL.open(path, .{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .artificial_sync_delay_ns = 3 * std.time.ns_per_ms,
    });
    defer wal.close();

    try std.testing.expectEqual(@as(u64, 1), try wal.append("delayed"));
    try std.testing.expectEqual(@as(u64, 3 * std.time.ns_per_ms), runtime.clock().nowNs());
    try std.testing.expectEqual(@as(u32, 1), side_effect.count);

    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 3 * std.time.ns_per_ms), stats.total_commit_ns);
    try std.testing.expectEqual(@as(u64, 3 * std.time.ns_per_ms), stats.total_wait_ns);
}

test "wal replay fixtures stay green" {
    try std.testing.expectError(error.InvalidFixture, wal_sim_fixture.parseAction("append_batch 5"));
    try std.testing.expectError(error.InvalidFixture, wal_sim_fixture.parseAction("append_batch 0"));
    try runWalReplayFixtures(std.testing.allocator);
}

test "wal sim soak stays green" {
    if (!storage_sim_soak) return;
    try runWalSoak(std.testing.allocator);
}

test "wal append and last lsn" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());

    const lsn1 = try wal.append("hello");
    try std.testing.expectEqual(@as(u64, 1), lsn1);
    try std.testing.expectEqual(@as(u64, 1), wal.lastLsn());

    const lsn2 = try wal.append("world");
    try std.testing.expectEqual(@as(u64, 2), lsn2);
    try std.testing.expectEqual(@as(u64, 2), wal.lastLsn());
}

test "wal compaction keeps the advancing cursor separate from disjoint history" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    const options: WalOptions = .{ .disable_compression = true };
    const count = 160;
    var payload: [32 * 1024]u8 = @splat(0x37);
    {
        var wal = try WAL.open(path, options);
        defer wal.close();
        for (1..count + 1) |lsn| {
            payload[0] = @intCast(lsn);
            try std.testing.expectEqual(lsn, try wal.appendSynced(&payload));
        }

        // Force multiple pressure cycles. An overlapping cursor in every
        // run makes a single foreground merge revisit most of the log.
        const stats = wal.store_owner.lsm.backend.snapshotWriteStats();
        try std.testing.expect(stats.compactions >= 2);
        try std.testing.expect(stats.compaction_max_input_bytes > 0);
        try std.testing.expect(stats.compaction_max_input_bytes < count * payload.len / 2);
    }

    var recovered = try WAL.open(path, options);
    defer recovered.close();
    try std.testing.expectEqual(count + 1, recovered.nextLsn());
    for (1..count + 1) |lsn| {
        payload[0] = @intCast(lsn);
        const entry = (try recovered.readAt(std.testing.allocator, lsn)).?;
        defer std.testing.allocator.free(entry.data);
        try std.testing.expectEqualSlices(u8, &payload, entry.data);
    }
}

test "wal reopens mixed cursor runs, truncates and recovers without a clean close" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    {
        // A one-byte prefix places the cursor and these LSNs in the same run.
        var wal = try WAL.open(path, .{ .lsm_options = .{ .run_partition_prefix_bytes = 1 } });
        defer wal.close();
        try std.testing.expect(wal.store_owner.lsm.backend.options.run_partition_key == null);
        const first = try wal.appendIdempotent("request", "digest", "old");
        try std.testing.expect(first.appended);
        try std.testing.expectEqual(1, first.lsn);
        for (2..36) |lsn| try std.testing.expectEqual(lsn, try wal.appendSynced("old"));
        try std.testing.expect(wal.store_owner.lsm.backend.snapshotWriteStats().flushes > 0);
    }
    {
        var wal = try WAL.open(path, .{});
        defer wal.abandonAfterCrash();
        for (36..129) |lsn| try std.testing.expectEqual(lsn, try wal.appendSynced("new"));
        try std.testing.expect(wal.store_owner.lsm.backend.snapshotWriteStats().compactions > 0);
        try wal.truncate(20);
        try wal.truncateAfter(120);
        try std.testing.expectEqual(121, try wal.appendSynced("replacement"));
    }

    var recovered = try WAL.open(path, .{});
    defer recovered.close();
    // The first payload was truncated, but its identity must survive the
    // mixed-run compaction and continue to reject a conflicting digest.
    const retry = try recovered.appendIdempotent("request", "digest", "old");
    try std.testing.expect(!retry.appended);
    try std.testing.expectEqual(1, retry.lsn);
    try std.testing.expectError(error.IdempotencyConflict, recovered.appendIdempotent("request", "other", "changed"));
    try std.testing.expectEqual(122, recovered.nextLsn());
    const entries = try recovered.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(101, entries.len);
    for (entries, 21..) |entry, lsn| {
        try std.testing.expectEqual(lsn, entry.lsn);
        try std.testing.expectEqualStrings(if (lsn < 36) "old" else if (lsn == 121) "replacement" else "new", entry.data);
    }
}

test "wal append batch assigns contiguous lsns" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    const batch = [_][]const u8{ "alpha", "beta", "gamma" };
    const result = try wal.appendBatch(&batch);

    try std.testing.expectEqual(@as(u64, 1), result.first_lsn);
    try std.testing.expectEqual(@as(usize, 3), result.count);
    try std.testing.expectEqual(@as(u64, 1), result.lsnAt(0));
    try std.testing.expectEqual(@as(u64, 3), result.lastLsn().?);
    try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());

    const entries = try wal.iterateFrom(alloc, 1);
    defer {
        for (entries) |entry| alloc.free(@constCast(entry.data));
        alloc.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 3), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].lsn);
    try std.testing.expectEqualStrings("alpha", entries[0].data);
    try std.testing.expectEqual(@as(u64, 2), entries[1].lsn);
    try std.testing.expectEqualStrings("beta", entries[1].data);
    try std.testing.expectEqual(@as(u64, 3), entries[2].lsn);
    try std.testing.expectEqualStrings("gamma", entries[2].data);
}

test "wal append batch and single append maintain lsn continuity across reopen" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var wal = try WAL.open(path, .{});
        defer wal.close();

        const batch = [_][]const u8{ "one", "two" };
        const result = try wal.appendBatch(&batch);
        try std.testing.expectEqual(@as(u64, 1), result.first_lsn);
        try std.testing.expectEqual(@as(u64, 2), result.lastLsn().?);

        const lsn3 = try wal.append("three");
        try std.testing.expectEqual(@as(u64, 3), lsn3);
    }

    {
        var wal = try WAL.open(path, .{});
        defer wal.close();

        try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());

        const batch = [_][]const u8{ "four", "five" };
        const result = try wal.appendBatch(&batch);
        try std.testing.expectEqual(@as(u64, 4), result.first_lsn);
        try std.testing.expectEqual(@as(u64, 5), result.lastLsn().?);

        const entries = try wal.iterateFrom(alloc, 1);
        defer {
            for (entries) |entry| alloc.free(@constCast(entry.data));
            alloc.free(entries);
        }

        try std.testing.expectEqual(@as(usize, 5), entries.len);
        try std.testing.expectEqualStrings("one", entries[0].data);
        try std.testing.expectEqualStrings("two", entries[1].data);
        try std.testing.expectEqualStrings("three", entries[2].data);
        try std.testing.expectEqualStrings("four", entries[3].data);
        try std.testing.expectEqualStrings("five", entries[4].data);
    }
}

test "wal append batch supports large entries" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    const large = try alloc.alloc(u8, large_entry_threshold * 2);
    defer alloc.free(large);
    @memset(large, 'x');

    const batch = [_][]const u8{ "small", large };
    const result = try wal.appendBatch(&batch);
    try std.testing.expectEqual(@as(u64, 1), result.first_lsn);
    try std.testing.expectEqual(@as(u64, 2), result.lastLsn().?);

    const entries = try wal.iterateFrom(alloc, 1);
    defer {
        for (entries) |entry| alloc.free(@constCast(entry.data));
        alloc.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqualStrings("small", entries[0].data);
    try std.testing.expectEqualStrings(large, entries[1].data);
}

test "wal stats track append and commit buckets" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    var device_model = storage_sim.ModeledDevice.init(std.testing.allocator);
    defer device_model.deinit();

    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{
        .backend = .lsm,
        .storage = device_model.storage(),
        .clock = runtime.clock(),
        .commit_scheduler = runtime.completionScheduler(),
        .group_commit_window_ns = 1 * std.time.ns_per_ms,
        .model_commit_backend_completions = true,
    });
    defer wal.close();

    _ = try wal.append("one");
    const batch = [_][]const u8{ "two", "three" };
    _ = try wal.appendBatch(&batch);

    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.append_calls);
    try std.testing.expectEqual(@as(u64, 1), stats.append_batch_calls);
    try std.testing.expectEqual(@as(u64, 3), stats.logical_entries);
    try std.testing.expectEqual(@as(u64, 2), stats.physical_commits);
    try std.testing.expect(stats.total_wait_ns > 0);
}

test "wal post-commit completion failure does not reuse durable lsn" {
    const FailingCompletion = struct {
        calls: u32 = 0,

        fn scheduler(self: *@This()) storage_sim.CompletionScheduler {
            return .{
                .ctx = self,
                .wait_ns_fn = wait,
            };
        }

        fn wait(ctx: ?*anyopaque, _: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.calls += 1;
            if (self.calls == 1) return error.InjectedCompletionFailure;
        }
    };

    var failing_completion = FailingCompletion{};

    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{
        .backend = .lsm_memory,
        .commit_scheduler = failing_completion.scheduler(),
        .artificial_sync_delay_ns = 1,
    });
    defer wal.close();

    var progress: backend_types.CommitProgress = .{};
    backend_types.commit_progress = &progress;
    defer backend_types.commit_progress = null;
    try std.testing.expectError(error.InjectedCompletionFailure, wal.appendIdempotent("key", "digest", "first"));
    try std.testing.expect(progress.maybe_applied);
    const retry = try wal.appendIdempotent("key", "digest", "first");
    try std.testing.expect(!retry.appended);
    try std.testing.expectEqual(@as(u64, 1), retry.lsn);

    try std.testing.expectEqual(@as(u32, 2), failing_completion.calls);
    _ = try wal.appendIdempotent("key", "digest", "first");
    try std.testing.expectEqual(@as(u32, 2), failing_completion.calls);
    failing_completion.calls = 0;
    progress.maybe_applied = false;
    try std.testing.expectError(error.InjectedCompletionFailure, wal.append("second"));
    try std.testing.expect(progress.maybe_applied);
    try std.testing.expectEqual(@as(u64, 2), wal.lastLsn());

    const entries = try wal.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].lsn);
    try std.testing.expectEqualStrings("first", entries[0].data);
    try std.testing.expectEqual(@as(u64, 2), entries[1].lsn);
    try std.testing.expectEqualStrings("second", entries[1].data);
}

test "wal concurrent progress observes committed positions across timeline rewind" {
    const io = std.testing.io;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    var wal = try WAL.open(path, .{ .backend = .lsm_memory });
    defer wal.close();
    try std.testing.expectEqual(@as(u64, 7), try wal.appendAt(7, "initial"));
    try std.testing.expectError(error.WalLsnMismatch, wal.appendAt(33, "duplicate bootstrap"));
    const bootstrap_stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), bootstrap_stats.append_calls);
    try std.testing.expectEqual(@as(u64, 1), bootstrap_stats.logical_entries);
    try std.testing.expectEqual(@as(u64, 1), bootstrap_stats.physical_commits);
    const Observer = struct {
        wal: *WAL,
        started: std.Io.Event = .unset,
        done: std.atomic.Value(bool) = .init(false),
        fn run(self: *@This()) !void {
            var previous: u64 = 0;
            self.started.set(std.testing.io);
            while (!self.done.load(.acquire)) {
                const sampled = self.wal.lastLsnSnapshot();
                try std.testing.expect(sampled >= previous);
                try std.testing.expect((try self.wal.appendBatch(&.{})).first_lsn > sampled);
                previous = sampled;
                std.Thread.yield() catch {};
            }
        }
    };
    var observer = Observer{ .wal = &wal };
    var reader = try io.concurrent(Observer.run, .{&observer});
    errdefer {
        observer.done.store(true, .release);
        _ = reader.await(io) catch {};
    }
    {
        defer observer.done.store(true, .release);
        observer.started.waitUncancelable(io);
        for (8..24) |lsn| try std.testing.expectEqual(@as(u64, lsn), try wal.append("row"));
    }
    try reader.await(io);
    try wal.truncateAfter(10);
    try std.testing.expectEqual(@as(u64, 10), wal.lastLsnSnapshot());
    try std.testing.expectEqual(@as(u64, 11), try wal.append("new timeline"));
}

test "wal group commit coalesces concurrent appends" {
    var runtime = storage_sim.Runtime.init(std.testing.allocator);
    defer runtime.deinit();

    const path: [*:0]const u8 = "/wal-group-commit-coalesce";
    var wal = try WAL.open(path, .{
        .backend = .lsm_memory,
        .clock = runtime.clock(),
        .group_commit_window_ns = 10 * std.time.ns_per_ms,
    });
    defer wal.close();

    const alpha_entries = [_][]const u8{ "alpha", "middle" };
    const beta_entries = [_][]const u8{"beta"};
    var request_a = AppendRequest{ .entries = &alpha_entries };
    var request_b = AppendRequest{ .entries = &beta_entries };

    wal.mutex.lockUncancelable(wal.sync_io);
    wal.stats.append_calls += 1;
    wal.stats.append_batch_calls += 1;
    wal.stats.logical_entries += 3;
    wal.enqueueAppendRequestLocked(&request_a);
    wal.enqueueAppendRequestLocked(&request_b);
    wal.coordinator_active = true;
    wal.mutex.unlock(wal.sync_io);

    wal.driveAppendCoordinator();

    try std.testing.expect(request_a.done);
    try std.testing.expect(request_b.done);
    if (request_a.err) |err| return err;
    if (request_b.err) |err| return err;

    try std.testing.expectEqual(@as(u64, 1), request_a.result.first_lsn);
    try std.testing.expectEqual(@as(usize, 2), request_a.result.count);
    try std.testing.expectEqual(@as(u64, 3), request_b.result.first_lsn);
    try std.testing.expectEqual(@as(usize, 1), request_b.result.count);

    const stats = wal.statsSnapshot();
    try std.testing.expectEqual(@as(u64, 1), stats.append_calls);
    try std.testing.expectEqual(@as(u64, 3), stats.logical_entries);
    try std.testing.expectEqual(@as(u64, 1), stats.physical_commits);
    try std.testing.expectEqual(@as(u64, 1), stats.grouped_commits);
    try std.testing.expectEqual(@as(u64, 2), stats.grouped_requests);
    try std.testing.expectEqual(@as(u64, 2), stats.max_requests_per_commit);

    const entries = try wal.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(entry.data);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 3), entries.len);
    try std.testing.expectEqualStrings("alpha", entries[0].data);
    try std.testing.expectEqualStrings("middle", entries[1].data);
    try std.testing.expectEqualStrings("beta", entries[2].data);
}

test "wal async-io group commit coalesces concurrent appends" {
    const Worker = ConcurrentAppendWorker;

    var attempt: usize = 0;
    while (attempt < 8) : (attempt += 1) {
        var buf: [256]u8 = undefined;
        const path = walTmpPath(&buf);
        defer cleanupWalDir(path);

        var wal = try WAL.open(path, .{
            .commit_backend = .async_io,
            .artificial_sync_delay_ns = 5 * std.time.ns_per_ms,
            .group_commit_window_ns = 50 * std.time.ns_per_ms,
        });
        defer wal.close();

        var workers = [_]Worker{
            .{ .wal = &wal, .payload = "alpha" },
            .{ .wal = &wal, .payload = "beta" },
        };
        try runConcurrentAppends(std.testing.io, &workers);
        const worker_a = workers[0];
        const worker_b = workers[1];

        if (worker_a.err) |err| return err;
        if (worker_b.err) |err| return err;

        const min_lsn = @min(worker_a.result, worker_b.result);
        const max_lsn = @max(worker_a.result, worker_b.result);
        try std.testing.expectEqual(@as(u64, 1), min_lsn);
        try std.testing.expectEqual(@as(u64, 2), max_lsn);

        const stats = wal.statsSnapshot();
        try std.testing.expectEqual(@as(u64, 2), stats.append_calls);
        try std.testing.expectEqual(@as(u64, 2), stats.logical_entries);
        if (stats.grouped_commits > 0) {
            try std.testing.expectEqual(@as(u64, 1), stats.physical_commits);
            try std.testing.expectEqual(@as(u64, 1), stats.grouped_commits);
            try std.testing.expectEqual(@as(u64, 2), stats.grouped_requests);
            try std.testing.expect(stats.max_requests_per_commit >= 2);
            return;
        }
    }

    return error.TestExpectedEqual;
}

test "wal async-io commit backend survives repeated append and reopen" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var wal = try WAL.open(path, .{ .commit_backend = .async_io });
        defer wal.close();

        var i: usize = 0;
        while (i < 8) : (i += 1) {
            var payload_buf: [32]u8 = undefined;
            const payload = try std.fmt.bufPrint(&payload_buf, "entry-{d}", .{i});
            try std.testing.expectEqual(@as(u64, @intCast(i + 1)), try wal.append(payload));
        }
    }

    {
        var wal = try WAL.open(path, .{ .commit_backend = .async_io });
        defer wal.close();
        try std.testing.expectEqual(@as(u64, 8), wal.lastLsn());
    }
}

test "wal async-io survives concurrent append burst" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{ .commit_backend = .async_io });
    defer wal.close();

    const payload = try alloc.alloc(u8, 256);
    defer alloc.free(payload);
    @memset(payload, 'x');

    const Worker = ConcurrentAppendWorker;

    var workers = [_]Worker{
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
    };

    try runConcurrentAppends(std.testing.io, &workers);
    for (workers) |worker| {
        if (worker.err) |err| return err;
    }

    try std.testing.expectEqual(@as(u64, 256), wal.lastLsn());
}

test "wal async-io survives grouped concurrent append burst" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{
        .commit_backend = .async_io,
        .group_commit_window_ns = 10 * std.time.ns_per_ms,
    });
    defer wal.close();

    const payload = try alloc.alloc(u8, 256);
    defer alloc.free(payload);
    @memset(payload, 'x');

    const Worker = ConcurrentAppendWorker;

    var workers = [_]Worker{
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
        .{ .wal = &wal, .payload = payload, .appends = 64 },
    };

    try runConcurrentAppends(std.testing.io, &workers);
    for (workers) |worker| {
        if (worker.err) |err| return err;
    }

    try std.testing.expectEqual(@as(u64, 256), wal.lastLsn());
    const stats = wal.statsSnapshot();
    try std.testing.expect(stats.grouped_commits > 0);
}

test "wal async-io survives plain then grouped concurrent runs in one process" {
    const runBurst = struct {
        fn run(path: [*:0]const u8, grouped: bool) !void {
            const alloc = std.testing.allocator;
            var wal = try WAL.open(path, .{
                .commit_backend = .async_io,
                .group_commit_window_ns = if (grouped) 10 * std.time.ns_per_ms else 0,
            });
            defer wal.close();

            const payload = try alloc.alloc(u8, 256);
            defer alloc.free(payload);
            @memset(payload, 'x');

            const Worker = ConcurrentAppendWorker;

            var workers = [_]Worker{
                .{ .wal = &wal, .payload = payload, .appends = 64 },
                .{ .wal = &wal, .payload = payload, .appends = 64 },
                .{ .wal = &wal, .payload = payload, .appends = 64 },
                .{ .wal = &wal, .payload = payload, .appends = 64 },
            };

            try runConcurrentAppends(std.testing.io, &workers);
            for (workers) |worker| {
                if (worker.err) |err| return err;
            }
        }
    }.run;

    var plain_buf: [256]u8 = undefined;
    const plain_path = walTmpPath(&plain_buf);
    defer cleanupWalDir(plain_path);
    try runBurst(plain_path, false);

    var grouped_buf: [256]u8 = undefined;
    const grouped_path = walTmpPath(&grouped_buf);
    defer cleanupWalDir(grouped_path);
    try runBurst(grouped_path, true);
}

test "wal truncate" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    _ = try wal.append("a");
    _ = try wal.append("b");
    _ = try wal.append("c");

    try wal.truncate(2);

    // After truncation, only LSN 3 should remain
    try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());
}

test "wal key-only truncation preserves the retained checkpoint and rewind cursor" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    const a = std.testing.allocator;
    const payload = try a.alloc(u8, 2 * 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 0xa5);
    {
        var wal = try WAL.open(path, .{ .backend = .lsm });
        defer wal.close();
        _ = try wal.appendBatch(&.{ payload, "old", payload, "new", payload });
        try wal.sync(true);
    }
    {
        var wal = try WAL.open(path, .{ .backend = .lsm });
        defer wal.close();
        try wal.truncate(2);
        try wal.truncateAfter(3);
    }
    var wal = try WAL.open(path, .{ .backend = .lsm });
    defer wal.close();
    try std.testing.expectEqual(3, wal.lastLsn());
    const entries = try wal.iterateFrom(a, 1);
    defer {
        for (entries) |entry| a.free(entry.data);
        a.free(entries);
    }
    try std.testing.expectEqual(1, entries.len);
    try std.testing.expectEqual(3, entries[0].lsn);
    try std.testing.expectEqualSlices(u8, payload, entries[0].data);
    try std.testing.expectEqual(4, try wal.append("replacement"));
}

test "wal reopen preserves state" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var w = try WAL.open(path, .{});
        defer w.close();
        _ = try w.append("first");
        _ = try w.append("second");
    }

    {
        var w = try WAL.open(path, .{});
        defer w.close();
        try std.testing.expectEqual(@as(u64, 2), w.lastLsn());
        const lsn3 = try w.append("third");
        try std.testing.expectEqual(@as(u64, 3), lsn3);
    }
}

test "wal prefix floor follows a sparse bootstrap and rewind below a deleted prefix" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    var wal = try WAL.open(path, .{});
    defer wal.close();
    const first = std.math.maxInt(u64) - 100;
    try std.testing.expectEqual(first, try wal.appendAt(first, "bootstrap"));
    try wal.truncate(std.math.maxInt(u64));
    try wal.truncateAfter(6);
    try std.testing.expectEqual(@as(u64, 7), try wal.append("new timeline"));
    try wal.truncate(7);
    try std.testing.expect((try wal.readAt(std.testing.allocator, 7)) == null);
    try std.testing.expectEqual(@as(u64, 8), wal.nextLsn());
}

test "wal truncation preserves a large checkpoint across prefix deletion and suffix rewind" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);
    const image = try alloc.alloc(u8, 1024 * 1024);
    defer alloc.free(image);
    @memset(image, 0x5a);
    {
        var wal = try WAL.open(path, .{});
        defer wal.close();
        _ = try wal.append(image);
        _ = try wal.append("delta");
        image[0] = 0x42;
        _ = try wal.append(image);
        _ = try wal.append("discard");
        try wal.truncate(2);
        try wal.truncateAfter(3);
    }
    var wal = try WAL.open(path, .{});
    defer wal.close();
    try std.testing.expectEqual(@as(u64, 4), try wal.append("replacement"));
    const entries = try wal.iterateFrom(alloc, 1);
    defer {
        for (entries) |entry| alloc.free(@constCast(entry.data));
        alloc.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqual(@as(u64, 3), entries[0].lsn);
    try std.testing.expectEqualSlices(u8, image, entries[0].data);
    try std.testing.expectEqualStrings("replacement", entries[1].data);
}

test "wal truncate then reopen keeps monotonic lsns" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var w = try WAL.open(path, .{});
        defer w.close();
        _ = try w.append("first");
        try w.truncate(1);
    }

    {
        var w = try WAL.open(path, .{});
        defer w.close();
        const lsn = try w.append("second");
        try std.testing.expectEqual(@as(u64, 2), lsn);
        try std.testing.expectEqual(@as(u64, 2), w.lastLsn());
    }
}

test "wal iterate from" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var w = try WAL.open(path, .{});
    defer w.close();

    _ = try w.append("alpha");
    _ = try w.append("beta");
    _ = try w.append("gamma");

    // Iterate from LSN 2
    const entries = try w.iterateFrom(alloc, 2);
    defer {
        for (entries) |e| alloc.free(@constCast(e.data));
        alloc.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqual(@as(u64, 2), entries[0].lsn);
    try std.testing.expectEqualStrings("beta", entries[0].data);
    try std.testing.expectEqual(@as(u64, 3), entries[1].lsn);
    try std.testing.expectEqualStrings("gamma", entries[1].data);
}

test "wal truncate then iterate" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var w = try WAL.open(path, .{});
    defer w.close();

    _ = try w.append("a");
    _ = try w.append("b");
    _ = try w.append("c");

    try w.truncate(2);

    // Only LSN 3 should remain
    const entries = try w.iterateFrom(alloc, 1);
    defer {
        for (entries) |e| alloc.free(@constCast(e.data));
        alloc.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(@as(u64, 3), entries[0].lsn);
    try std.testing.expectEqualStrings("c", entries[0].data);
}

test "wal streaming iteration" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var w = try WAL.open(path, .{});
    defer w.close();

    _ = try w.append("alpha");
    _ = try w.append("beta");
    _ = try w.append("gamma");

    // Streaming from LSN 2
    const StreamCtx = struct {
        var lsns: [3]u64 = undefined;
        var count: usize = 0;
        fn cb(entry: WalEntry) anyerror!WAL.ScanAction {
            lsns[count] = entry.lsn;
            count += 1;
            return .@"continue";
        }
    };
    StreamCtx.count = 0;

    try w.iterateFromStreaming(2, &StreamCtx.cb);
    try std.testing.expectEqual(@as(usize, 2), StreamCtx.count);
    try std.testing.expectEqual(@as(u64, 2), StreamCtx.lsns[0]);
    try std.testing.expectEqual(@as(u64, 3), StreamCtx.lsns[1]);

    // Verify matches non-streaming
    const entries = try w.iterateFrom(alloc, 2);
    defer {
        for (entries) |e| alloc.free(@constCast(e.data));
        alloc.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 2), entries.len);
}

test "wal supports large entries" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var w = try WAL.open(path, .{});
    defer w.close();

    const payload = try alloc.alloc(u8, large_entry_threshold * 2);
    defer alloc.free(payload);
    @memset(payload, 'x');

    const lsn = try w.append(payload);
    try std.testing.expectEqual(@as(u64, 1), lsn);

    const entries = try w.iterateFrom(alloc, 1);
    defer {
        for (entries) |e| alloc.free(@constCast(e.data));
        alloc.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings(payload, entries[0].data);
}

test "wal iterateFrom replays many large entries after reopen" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    const entry_count = 256;
    const payload = try alloc.alloc(u8, large_entry_threshold * 2);
    defer alloc.free(payload);
    for (payload, 0..) |*byte, idx| byte.* = @intCast(idx % 251);

    {
        var w = try WAL.open(path, .{});
        defer w.close();

        var i: usize = 0;
        while (i < entry_count) : (i += 1) {
            payload[0] = @intCast(i % 251);
            _ = try w.append(payload);
        }
    }

    {
        var w = try WAL.open(path, .{});
        defer w.close();

        const entries = try w.iterateFrom(alloc, 129);
        defer {
            for (entries) |e| alloc.free(@constCast(e.data));
            alloc.free(entries);
        }

        try std.testing.expectEqual(@as(usize, entry_count - 128), entries.len);
        try std.testing.expectEqual(@as(u64, 129), entries[0].lsn);
        try std.testing.expectEqual(@as(u64, entry_count), entries[entries.len - 1].lsn);
        try std.testing.expectEqual(@as(usize, payload.len), entries[0].data.len);
        try std.testing.expectEqual(@as(usize, payload.len), entries[entries.len - 1].data.len);
        try std.testing.expectEqual(@as(u8, 128 % 251), entries[0].data[0]);
        try std.testing.expectEqual(@as(u8, (entry_count - 1) % 251), entries[entries.len - 1].data[0]);
    }
}

test "wal replay skips corrupt tail entries" {
    const alloc = std.testing.allocator;
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var w = try WAL.open(path, .{});
        defer w.close();

        _ = try w.append("alpha");
        _ = try w.append("beta");

        var txn = try w.beginWriteTxn();
        errdefer txn.abort();
        const corrupt_key = std.mem.toBytes(std.mem.nativeToBig(u64, 2));
        try txn.put(&corrupt_key, &[_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 });
        try txn.commit();
    }

    {
        var w = try WAL.open(path, .{});
        defer w.close();

        const entries = try w.iterateFrom(alloc, 1);
        defer {
            for (entries) |e| alloc.free(@constCast(e.data));
            alloc.free(entries);
        }

        try std.testing.expectEqual(@as(usize, 1), entries.len);
        try std.testing.expectEqual(@as(u64, 1), entries[0].lsn);
        try std.testing.expectEqualStrings("alpha", entries[0].data);

        const Recorder = struct {
            lsns: std.ArrayListUnmanaged(u64) = .empty,
            var recorder: @This() = .{};

            fn callback(entry: WalEntry) !WAL.ScanAction {
                try recorder.lsns.append(std.testing.allocator, entry.lsn);
                try std.testing.expectEqualStrings("alpha", entry.data);
                return .@"continue";
            }
        };

        Recorder.recorder = .{};
        defer Recorder.recorder.lsns.deinit(alloc);
        try w.iterateFromStreaming(1, Recorder.callback);
        try std.testing.expectEqual(@as(usize, 1), Recorder.recorder.lsns.items.len);
        try std.testing.expectEqual(@as(u64, 1), Recorder.recorder.lsns.items[0]);
    }
}

test "decodeWalValue rejects oversized declared payload length" {
    var value = [_]u8{ 0, 0, 0, 0, 0, 0, 0, 0 };
    value[0..4].* = std.mem.toBytes(std.mem.nativeToLittle(u32, std.math.maxInt(u32)));
    try std.testing.expectError(error.CorruptWal, decodeWalValue(&value));
}

test "wal backend adapters expose txn cursor operations" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    const key = std.mem.toBytes(std.mem.nativeToBig(u64, 7));

    {
        var txn = try wal.beginWriteTxn();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put(&key, "value");
        {
            // Cursors must close before commit: committing with an open
            // cursor fails closed with error.TransactionCursorActive.
            var cur = try write.openCursor();
            defer cur.close();
            try std.testing.expectEqualStrings(&key, (try cur.start(.{})).?.key);
        }
        try write.commit();
    }

    {
        var txn = try wal.beginReadTxn();
        defer txn.abort();
        var read = txn.readAdapter();
        try std.testing.expectEqualStrings("value", try read.get(&key));
    }
}

test "wal backend store opens concrete txn handles" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{});
    defer wal.close();

    const key = std.mem.toBytes(std.mem.nativeToBig(u64, 8));
    var backend = wal.backendStore();
    try std.testing.expectEqual(backend_types.WriteBatchMode.atomic, backend.capabilities().write_batches);

    {
        var txn = try backend.beginWrite();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put(&key, "value2");
        try write.commit();
    }

    {
        var txn = try backend.beginRead();
        defer txn.abort();
        var read = txn.readAdapter();
        try std.testing.expectEqualStrings("value2", try read.get(&key));
    }

    {
        var batch = try backend.beginBatch();
        errdefer batch.abort();
        var write = batch.writeAdapter();
        try write.put(&key, "value3");
        try write.commit();
    }
}

test "wal can use lsm backend for append reopen and truncate" {
    var buf: [256]u8 = undefined;
    const path = walTmpPath(&buf);
    defer cleanupWalDir(path);

    {
        var wal = try WAL.open(path, .{ .backend = .lsm });
        defer wal.close();

        try std.testing.expectEqual(StorageBackend.lsm, (WalOptions{ .backend = .lsm }).resolvedBackend());
        try std.testing.expectEqual(@as(u64, 1), try wal.append("alpha"));
        const batch = try wal.appendBatch(&.{ "beta", "gamma" });
        try std.testing.expectEqual(@as(u64, 2), batch.first_lsn);
        try std.testing.expectEqual(@as(usize, 2), batch.count);
        try wal.truncate(2);
    }

    {
        var wal = try WAL.open(path, .{ .backend = .lsm });
        defer wal.close();

        try std.testing.expectEqual(@as(u64, 3), wal.lastLsn());
        const entries = try wal.iterateFrom(std.testing.allocator, 1);
        defer {
            for (entries) |entry| std.testing.allocator.free(@constCast(entry.data));
            std.testing.allocator.free(entries);
        }

        try std.testing.expectEqual(@as(usize, 1), entries.len);
        try std.testing.expectEqual(@as(u64, 3), entries[0].lsn);
        try std.testing.expectEqualStrings("gamma", entries[0].data);
    }
}

test "wal full durability does not repeat an already durable lsm commit" {
    var buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&buf, "lsm-single-durable-boundary");
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{ .backend = .lsm });
    defer wal.close();

    _ = try wal.append("warmup");
    const before = wal.statsSnapshot();
    _ = try wal.append("measured");
    const after = wal.statsSnapshot();

    try std.testing.expectEqual(@as(u64, 1), after.inner_segment_syncs - before.inner_segment_syncs);
    try std.testing.expectEqual(@as(u64, 0), after.inner_index_syncs - before.inner_index_syncs);
    try std.testing.expectEqual(@as(u64, 0), after.post_commit_segment_syncs - before.post_commit_segment_syncs);
    try std.testing.expectEqual(@as(u64, 0), after.post_commit_index_syncs - before.post_commit_index_syncs);
}

test "wal retains post commit sync when lsm commit is not durable" {
    var buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&buf, "lsm-post-commit-durable-boundary");
    defer cleanupWalDir(path);

    var wal = try WAL.open(path, .{
        .backend = .lsm,
        .lsm_options = .{
            .backend = .{ .durability = .none },
            .wal_sync_on_commit = false,
        },
    });
    defer wal.close();

    _ = try wal.append("warmup");
    const before = wal.statsSnapshot();
    _ = try wal.append("measured");
    const after = wal.statsSnapshot();

    try std.testing.expectEqual(@as(u64, 0), after.inner_segment_syncs - before.inner_segment_syncs);
    try std.testing.expectEqual(@as(u64, 0), after.inner_index_syncs - before.inner_index_syncs);
    try std.testing.expectEqual(@as(u64, 1), after.post_commit_segment_syncs - before.post_commit_segment_syncs);
    try std.testing.expectEqual(@as(u64, 1), after.post_commit_index_syncs - before.post_commit_index_syncs);
}

test "wal read-only lsm backend does not create missing root" {
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    const path_raw = try std.fmt.allocPrint(std.testing.allocator, ".zig-cache/tmp/{s}/wal-readonly-lsm-missing", .{tmp.sub_path});
    defer std.testing.allocator.free(path_raw);
    const path = try std.testing.allocator.dupeSentinel(u8, path_raw, 0);
    defer std.testing.allocator.free(path);

    var io_impl = std.Io.Threaded.init(std.testing.allocator, .{});
    defer io_impl.deinit();
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io_impl.io(), path_raw, .{}));
    var wal = try WAL.open(path, .{
        .backend = .lsm,
        .read_only = true,
    });
    defer wal.close();
    try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().access(io_impl.io(), path_raw, .{}));
}

test "wal can use in-memory lsm backend without creating durable state" {
    var buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&buf, "lsm-memory");

    var wal = try WAL.open(path, .{ .backend = .lsm_memory });
    defer wal.close();

    try std.testing.expectEqual(@as(u64, 1), try wal.append("alpha"));
    const entries = try wal.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(@constCast(entry.data));
        std.testing.allocator.free(entries);
    }

    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings("alpha", entries[0].data);
    try wal.truncate(1);
    const remaining = try wal.iterateFrom(std.testing.allocator, 1);
    defer std.testing.allocator.free(remaining);
    try std.testing.expectEqual(@as(usize, 0), remaining.len);

    try std.testing.expectEqual(StorageBackend.lsm, (WalOptions{}).resolvedBackend());
    try std.testing.expectError(error.FileNotFound, std.Io.Dir.cwd().openDir(std.testing.io, std.mem.span(path), .{}));
}

test "wal routes lsm profile options" {
    var buf: [256]u8 = undefined;
    const path = walTmpPathWithSuffix(&buf, "lsm-options");

    var wal = try WAL.open(path, .{
        .backend = .lsm_memory,
        .lsm_options = .{ .flush_threshold = 37 },
    });
    defer wal.close();

    switch (wal.store_owner) {
        .lsm => |handle| try std.testing.expectEqual(@as(usize, 37), handle.backend.options.flush_threshold),
    }
}

fn cleanupWalDir(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}
