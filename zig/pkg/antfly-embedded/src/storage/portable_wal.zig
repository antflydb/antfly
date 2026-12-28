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
const Crc32 = @import("antfly_hash").Crc32;
const platform_sync = @import("antfly_platform").sync;
const Allocator = std.mem.Allocator;
const lsm_backend = @import("lsm_backend/mod.zig");
const storage_io = @import("lsm_backend/storage_io.zig");
const storage_sim = @import("sim_runtime.zig");

pub const CommitStats = struct {};

test "portable WAL read-only mutations fail without changing persisted bytes" {
    var memory = storage_io.MemoryStorage.init(std.testing.allocator);
    defer memory.deinit();
    const storage = memory.storage();
    var writer = try WAL.open("/wal", .{ .storage = storage });
    try std.testing.expectEqual(@as(u64, 1), try writer.append("retained"));
    writer.abandonAfterCrash();

    const original = try storage.readFileAlloc(std.testing.allocator, "/wal/log.bin", 1024);
    defer std.testing.allocator.free(original);
    var reader = try WAL.open("/wal", .{ .storage = storage, .read_only = true });
    defer reader.close();
    try std.testing.expectError(error.ReadOnly, reader.append("forbidden"));
    try std.testing.expectError(error.ReadOnly, reader.appendBatch(&.{}));
    try std.testing.expectError(error.ReadOnly, reader.truncate(1));
    try reader.checkpointLsmWalAfterDurableBoundary();
    const persisted = try storage.readFileAlloc(std.testing.allocator, "/wal/log.bin", 1024);
    defer std.testing.allocator.free(persisted);
    try std.testing.expectEqualSlices(u8, original, persisted);
    const entries = try reader.iterateFrom(std.testing.allocator, 1);
    defer {
        for (entries) |entry| std.testing.allocator.free(@constCast(entry.data));
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings("retained", entries[0].data);
}

test "portable WAL rejects protected mounts before consulting plaintext storage" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var memory = storage_io.MemoryStorage.init(a);
    defer memory.deinit();
    const storage = memory.storage();
    var protection = lsm_backend.WalProtection.initForStore(io, &@as([32]u8, @splat(7)), @splat(2));
    defer protection.deinit();
    var ring = @import("../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = "unopened" };
    for ([_]bool{ false, true }) |read_only| {
        var opts: WalOptions = .{ .storage = storage, .read_only = read_only };
        opts.lsm_options.wal_protection = &protection;
        try std.testing.expectError(error.InvalidProtectedSegmentConfiguration, WAL.open("/wal", opts));
        opts.lsm_options.wal_protection = null;
        opts.lsm_options.directory_key = .{ .io = io, .provider = ring.provider(), .owner = "child" };
        try std.testing.expectError(error.InvalidProtectedSegmentConfiguration, WAL.open("/wal", opts));
    }
    try std.testing.expectEqual(0, memory.files.count());
}

pub const CommitBackend = enum {
    sync,
    worker_thread,
    async_io,
    adaptive,
};

pub const StorageBackend = enum {
    lsm,
    lsm_memory,
};

pub const WalOptions = struct {
    read_only: bool = false,
    map_size: usize = 64 * 1024 * 1024,
    no_sync: bool = false,
    artificial_sync_delay_ns: u64 = 0,
    group_commit_window_ns: u64 = 0,
    group_commit_max_requests: usize = 64,
    commit_backend: CommitBackend = .adaptive,
    backend: ?StorageBackend = null,
    storage: ?storage_io.Storage = null,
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
        return self.first_lsn + @as(u64, @intCast(self.count - 1));
    }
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
};

pub const FullStats = struct {
    wal: WalStats,
    commit: ?CommitStats,
};

pub const ScanAction = enum {
    @"continue",
    stop,
};

pub const WAL = struct {
    alloc: Allocator,
    read_only: bool = false,
    storage: storage_io.Storage,
    root_path: []u8,
    log_path: []u8,
    next_lsn: @import("antfly_platform").atomic.Value(u64),
    log_bytes: []u8,
    mutex: std.atomic.Mutex = .unlocked,
    stats: WalStats = .{},

    pub fn open(path: [*:0]const u8, opts: WalOptions) !WAL {
        // This log is a flat byte stream, never an LSM mount. Opening a
        // protected child here would silently discard its key and scope.
        if (opts.lsm_options.wal_protection != null or opts.lsm_options.directory_key != null)
            return error.InvalidProtectedSegmentConfiguration;
        const storage = opts.storage orelse return error.MissingStorageBackend;
        const alloc = std.heap.page_allocator;
        const root_path = try alloc.dupe(u8, std.mem.span(path));
        errdefer alloc.free(root_path);
        const log_path = try std.fmt.allocPrint(alloc, "{s}/log.bin", .{root_path});
        errdefer alloc.free(log_path);

        if (!opts.read_only) try storage.createDirPath(root_path);

        const log_bytes = storage.readFileAlloc(alloc, log_path, std.math.maxInt(usize)) catch |err| switch (err) {
            error.FileNotFound => try alloc.alloc(u8, 0),
            else => return err,
        };
        errdefer alloc.free(log_bytes);

        return .{
            .alloc = alloc,
            .read_only = opts.read_only,
            .storage = storage,
            .root_path = root_path,
            .log_path = log_path,
            .next_lsn = .init(computeNextLsn(log_bytes)),
            .log_bytes = log_bytes,
        };
    }

    /// Portable WAL owns buffers only; crash abandonment never publishes them.
    pub fn abandonAfterCrash(self: *WAL) void {
        self.close();
    }

    pub fn close(self: *WAL) void {
        self.alloc.free(self.root_path);
        self.alloc.free(self.log_path);
        self.alloc.free(self.log_bytes);
        self.* = undefined;
    }

    pub fn append(self: *WAL, data: []const u8) !u64 {
        const result = try self.appendBatch(&.{data});
        return result.first_lsn;
    }

    pub fn appendBatch(self: *WAL, entries: []const []const u8) !BatchAppendResult {
        if (self.read_only) return error.ReadOnly;
        if (entries.len == 0) {
            return .{ .first_lsn = self.next_lsn.load(.acquire), .count = 0 };
        }

        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        const first_lsn = self.next_lsn.load(.monotonic);

        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(self.alloc);
        try bytes.appendSlice(self.alloc, self.log_bytes);

        for (entries, 0..) |entry, i| {
            const lsn = first_lsn + @as(u64, @intCast(i));
            try appendEncodedEntry(self.alloc, &bytes, lsn, entry);
        }

        const owned = try bytes.toOwnedSlice(self.alloc);
        errdefer self.alloc.free(owned);
        try self.storage.writeFileAbsolute(self.log_path, owned);

        self.alloc.free(self.log_bytes);
        self.log_bytes = owned;
        self.next_lsn.store(first_lsn + @as(u64, @intCast(entries.len)), .release);

        if (entries.len == 1) {
            self.stats.append_calls += 1;
        } else {
            self.stats.append_batch_calls += 1;
        }
        self.stats.logical_entries += @intCast(entries.len);
        self.stats.physical_commits += 1;
        if (entries.len > 1) {
            self.stats.grouped_commits += 1;
            self.stats.grouped_requests += @intCast(entries.len);
        }
        self.stats.max_entries_per_commit = @max(self.stats.max_entries_per_commit, @as(u64, @intCast(entries.len)));
        self.stats.max_requests_per_commit = @max(self.stats.max_requests_per_commit, @as(u64, @intCast(entries.len)));

        return .{
            .first_lsn = first_lsn,
            .count = entries.len,
        };
    }

    pub fn statsSnapshot(self: *WAL) WalStats {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        return self.stats;
    }

    pub fn commitStatsSnapshot(_: *WAL) ?CommitStats {
        return null;
    }

    pub fn fullStatsSnapshot(self: *WAL) FullStats {
        return .{
            .wal = self.statsSnapshot(),
            .commit = null,
        };
    }

    pub fn truncate(self: *WAL, up_to_lsn: u64) !void {
        if (self.read_only) return error.ReadOnly;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        var bytes: std.ArrayListUnmanaged(u8) = .empty;
        defer bytes.deinit(self.alloc);

        var it = EntryIterator.init(self.log_bytes);
        while (try it.next()) |entry| {
            if (entry.lsn <= up_to_lsn) continue;
            try appendEncodedEntry(self.alloc, &bytes, entry.lsn, entry.data);
        }

        const owned = try bytes.toOwnedSlice(self.alloc);
        errdefer self.alloc.free(owned);
        try self.storage.writeFileAbsolute(self.log_path, owned);

        self.alloc.free(self.log_bytes);
        self.log_bytes = owned;
        self.next_lsn.store(computeNextLsn(self.log_bytes), .release);
    }

    pub fn iterateFrom(self: *WAL, alloc: Allocator, from_lsn: u64) ![]WalEntry {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        var results: std.ArrayListUnmanaged(WalEntry) = .empty;
        errdefer {
            for (results.items) |entry| alloc.free(@constCast(entry.data));
            results.deinit(alloc);
        }

        var it = EntryIterator.init(self.log_bytes);
        while (try it.next()) |entry| {
            if (entry.lsn < from_lsn) continue;
            try results.ensureUnusedCapacity(alloc, 1);
            results.appendAssumeCapacity(.{
                .lsn = entry.lsn,
                .data = try alloc.dupe(u8, entry.data),
            });
        }

        return try results.toOwnedSlice(alloc);
    }

    pub fn iterateFromStreaming(
        self: *WAL,
        from_lsn: u64,
        callback: *const fn (entry: WalEntry) anyerror!ScanAction,
    ) !void {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();

        var it = EntryIterator.init(self.log_bytes);
        while (try it.next()) |entry| {
            if (entry.lsn < from_lsn) continue;
            const action = try callback(.{
                .lsn = entry.lsn,
                .data = entry.data,
            });
            if (action == .stop) return;
        }
    }

    pub fn lastLsn(self: *const WAL) u64 {
        return self.next_lsn.load(.acquire) -| 1;
    }

    pub fn sync(_: *WAL, _: bool) !void {}

    /// Whole-file publication has no separate physical LSM WAL to checkpoint.
    pub fn checkpointLsmWalAfterDurableBoundary(_: *WAL) !void {}
};

const ParsedEntry = struct {
    lsn: u64,
    data: []const u8,
};

const EntryIterator = struct {
    bytes: []const u8,
    pos: usize = 0,

    fn init(bytes: []const u8) EntryIterator {
        return .{ .bytes = bytes };
    }

    fn next(self: *EntryIterator) !?ParsedEntry {
        if (self.pos >= self.bytes.len) return null;
        if (self.bytes.len - self.pos < 16) return error.CorruptWal;

        const lsn = std.mem.readInt(u64, self.bytes[self.pos..][0..8], .little);
        self.pos += 8;

        const data_len_u32 = std.mem.readInt(u32, self.bytes[self.pos..][0..4], .little);
        self.pos += 4;
        const data_len: usize = @intCast(data_len_u32);

        if (self.bytes.len - self.pos < data_len + 4) return error.CorruptWal;
        const data = self.bytes[self.pos .. self.pos + data_len];
        self.pos += data_len;

        const stored_crc = std.mem.readInt(u32, self.bytes[self.pos..][0..4], .little);
        self.pos += 4;

        var crc = Crc32.init();
        crc.update(std.mem.asBytes(&data_len_u32));
        crc.update(data);
        if (crc.final() != stored_crc) return error.CorruptWal;

        return .{
            .lsn = lsn,
            .data = data,
        };
    }
};

fn appendEncodedEntry(alloc: Allocator, bytes: *std.ArrayListUnmanaged(u8), lsn: u64, data: []const u8) !void {
    const data_len_u32: u32 = @intCast(data.len);
    try bytes.ensureUnusedCapacity(alloc, 8 + 4 + data.len + 4);
    bytes.appendSliceAssumeCapacity(std.mem.asBytes(&lsn));
    bytes.appendSliceAssumeCapacity(std.mem.asBytes(&data_len_u32));
    bytes.appendSliceAssumeCapacity(data);

    var crc = Crc32.init();
    crc.update(std.mem.asBytes(&data_len_u32));
    crc.update(data);
    const stored_crc = crc.final();
    bytes.appendSliceAssumeCapacity(std.mem.asBytes(&stored_crc));
}

fn computeNextLsn(bytes: []const u8) u64 {
    var it = EntryIterator.init(bytes);
    var next_lsn: u64 = 1;
    while (true) {
        const maybe_entry = it.next() catch break;
        const entry = maybe_entry orelse break;
        next_lsn = entry.lsn + 1;
    }
    return next_lsn;
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

test "portable WAL owned reads unwind and progress follows the retained timeline" {
    const alloc = std.testing.allocator;
    var memory = storage_io.MemoryStorage.init(alloc);
    defer memory.deinit();
    var wal = try WAL.open("/wal", .{ .storage = memory.storage() });
    defer wal.close();
    _ = try wal.appendBatch(&.{ "one", "two" });
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, struct {
        fn read(a: Allocator, log: *WAL) !void {
            const entries = try log.iterateFrom(a, 1);
            defer {
                for (entries) |entry| a.free(entry.data);
                a.free(entries);
            }
            try std.testing.expectEqual(@as(usize, 2), entries.len);
            try std.testing.expectEqualStrings("two", entries[1].data);
        }
    }.read, .{&wal});
    try std.testing.expectEqual(@as(u64, 2), wal.lastLsn());
    try std.testing.expectEqual(@as(u64, 3), (try wal.appendBatch(&.{})).first_lsn);
    try wal.truncate(2);
    try std.testing.expectEqual(@as(u64, 0), wal.lastLsn());
    try std.testing.expectEqual(@as(u64, 1), (try wal.appendBatch(&.{})).first_lsn);
}

test "portable WAL progress stays consistent for concurrent readers" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    const io = std.testing.io;
    var memory = storage_io.MemoryStorage.init(std.testing.allocator);
    defer memory.deinit();
    var wal = try WAL.open("/wal", .{ .storage = memory.storage() });
    defer wal.close();

    const Observer = struct {
        wal: *WAL,
        sampled: std.Io.Event = .unset,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) !void {
            var previous: u64 = 0;
            while (true) {
                const last = self.wal.lastLsn();
                const next = (try self.wal.appendBatch(&.{})).first_lsn;
                self.sampled.set(std.testing.io);
                try std.testing.expect(last >= previous and next > last);
                previous = next - 1;
                if (self.done.load(.acquire)) return;
                std.Thread.yield() catch {};
            }
        }
    };
    var observer: Observer = .{ .wal = &wal };
    var reader = try io.concurrent(Observer.run, .{&observer});
    {
        errdefer {
            observer.done.store(true, .release);
            _ = reader.await(io) catch {};
        }
        observer.sampled.waitUncancelable(io);
        for (1..33) |i| try std.testing.expectEqual(@as(u64, i), try wal.append("row"));
    }
    observer.done.store(true, .release);
    try reader.await(io);
    try std.testing.expectEqual(@as(u64, 32), wal.lastLsn());
    try wal.truncate(32);
    try std.testing.expectEqual(@as(u64, 1), try wal.append("new timeline"));
}
