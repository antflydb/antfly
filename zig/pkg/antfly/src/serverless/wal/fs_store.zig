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
const Allocator = std.mem.Allocator;
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const wal_types = @import("types.zig");
const wal_store = @import("store.zig");
const record_codec = @import("record_codec.zig");

pub const FsStore = struct {
    alloc: Allocator,
    root_dir: []u8,
    mutex: std.atomic.Mutex = .unlocked,

    pub fn init(alloc: Allocator, root_dir: []const u8) !FsStore {
        var io_impl = threadedIo();
        defer io_impl.deinit();
        try fs_paths.createDirPathPortable(io_impl.io(), root_dir);
        return .{
            .alloc = alloc,
            .root_dir = try alloc.dupe(u8, root_dir),
        };
    }

    pub fn deinit(self: *FsStore) void {
        self.alloc.free(self.root_dir);
        self.* = undefined;
    }

    pub fn walStore(self: *FsStore) wal_store.WalStore {
        return .{
            .allocator = self.alloc,
            .ptr = self,
            .vtable = &vtable,
        };
    }

    pub fn append(self: *FsStore, namespace: []const u8, timestamp_ns: u64, payload: []const u8) !u64 {
        return (try self.appendRecords(namespace, timestamp_ns, &.{payload}, null, null, false)).?.start_lsn;
    }

    pub fn appendIdempotent(
        self: *FsStore,
        namespace: []const u8,
        timestamp_ns: u64,
        payload: []const u8,
        operation_id: []const u8,
    ) !u64 {
        return (try self.appendIdempotentMaybeLatest(namespace, timestamp_ns, payload, operation_id, null)).?;
    }

    pub fn appendIdempotentIfLatest(
        self: *FsStore,
        namespace: []const u8,
        timestamp_ns: u64,
        payload: []const u8,
        operation_id: []const u8,
        expected_latest_lsn: u64,
    ) !?u64 {
        return try self.appendIdempotentMaybeLatest(
            namespace,
            timestamp_ns,
            payload,
            operation_id,
            expected_latest_lsn,
        );
    }

    /// Appends `payloads` as one contiguous range exactly once, only while the
    /// namespace's latest LSN is `expected_latest_lsn` (`VersionConflict`
    /// otherwise). All records carry the same identity so a replay verifies
    /// both the payloads and the exact extent of the committed operation.
    pub fn appendBatchIdempotentIfLatest(
        self: *FsStore,
        namespace: []const u8,
        timestamp_ns: u64,
        payloads: []const []const u8,
        operation_id: []const u8,
        expected_latest_lsn: u64,
    ) !wal_types.BatchResult {
        return (try self.appendRecords(namespace, timestamp_ns, payloads, operation_id, expected_latest_lsn, true)) orelse error.VersionConflict;
    }

    fn appendIdempotentMaybeLatest(
        self: *FsStore,
        namespace: []const u8,
        timestamp_ns: u64,
        payload: []const u8,
        operation_id: []const u8,
        expected_latest_lsn: ?u64,
    ) !?u64 {
        const result = try self.appendRecords(namespace, timestamp_ns, &.{payload}, operation_id, expected_latest_lsn, false);
        return if (result) |range| range.start_lsn else null;
    }

    fn appendRecords(self: *FsStore, namespace: []const u8, timestamp_ns: u64, payloads: []const []const u8, operation_id: ?[]const u8, expected_latest_lsn: ?u64, batch: bool) !?wal_types.BatchResult {
        if (operation_id) |id| if (id.len == 0 or id.len > std.math.maxInt(u16)) return error.InvalidWalOperationId;
        if (payloads.len == 0 or payloads.len > 1024) return error.InvalidWalBatch;
        if (payloads[0].len > record_codec.idempotent_payload_max) return error.WalRecordTooLarge;
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var io_impl = threadedIo();
        defer io_impl.deinit();
        const io = io_impl.io();
        var locked = try LockedNamespace.open(self, io, namespace);
        defer locked.close(io);
        const dir = locked.dir;
        const source = dir.openFile(io, "wal.log", .{}) catch |err| switch (err) {
            error.FileNotFound => null,
            else => return err,
        };
        defer if (source) |f| f.close(io);
        const length = if (source) |f| try f.length(io) else 0;
        const first = if (source) |file| blk: {
            var scan: LogScanner = .{ .file = file, .io = io, .length = length };
            var latest: u64 = 0;
            while (try scan.next()) |record| {
                latest = record.lsn;
                const id = operation_id orelse continue;
                if (!try scan.matches(record.operation_id_offset, record.operation_id_len, id)) continue;
                if (record.lsn == 0) return error.InvalidWal;
                if (batch and record.lsn - 1 != expected_latest_lsn.?) return error.VersionConflict;
                return try scan.verifyReplay(record, timestamp_ns, payloads, id);
            }
            break :blk try std.math.add(u64, latest, 1);
        } else if (try readNextState(self.alloc, io, dir)) |state| state.next_lsn else 1;
        if (first == 0) return error.InvalidWal;
        if (expected_latest_lsn) |expected| if (first - 1 != expected) return null;
        const next_lsn = try std.math.add(u64, first, payloads.len);
        var replacement = try dir.createFileAtomic(io, "wal.log", .{ .replace = true });
        defer replacement.deinit(io);
        if (source) |file| try copyRange(file, io, 0, length, replacement.file);
        var offset = length;
        for (payloads, 0..) |payload, i| {
            const encoded = if (operation_id) |id| try record_codec.encodeIdempotentRecordAlloc(self.alloc, first + i, timestamp_ns, payload, id) else try record_codec.encodeRecordAlloc(self.alloc, first + i, timestamp_ns, payload);
            defer self.alloc.free(encoded);
            try replacement.file.writePositionalAll(io, encoded, offset);
            offset += encoded.len;
        }
        try publishReplacement(io, dir, &replacement, next_lsn, offset, source != null);
        return .{ .start_lsn = first, .end_lsn = next_lsn - 1 };
    }

    pub fn readFromAlloc(self: *FsStore, alloc: Allocator, namespace: []const u8, start_lsn: u64) ![]wal_types.Record {
        const log_path = try logPathAlloc(alloc, self.root_dir, namespace);
        defer alloc.free(log_path);
        const raw = readFileAlloc(alloc, log_path) catch |err| switch (err) {
            error.FileNotFound => return try alloc.alloc(wal_types.Record, 0),
            else => return err,
        };
        defer alloc.free(raw);

        return try record_codec.decodeRecordsFromAlloc(alloc, raw, start_lsn);
    }

    pub fn latestLsn(self: *FsStore, namespace: []const u8) !u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var io_impl = threadedIo();
        defer io_impl.deinit();
        const io = io_impl.io();
        var locked = try LockedNamespace.open(self, io, namespace);
        defer locked.close(io);
        const dir = locked.dir;
        const file = dir.openFile(io, "wal.log", .{}) catch |err| switch (err) {
            error.FileNotFound => return if (try readNextState(self.alloc, io, dir)) |state| state.next_lsn -| 1 else 0,
            else => return err,
        };
        defer file.close(io);
        const length = try file.length(io);
        // An existing log can reconstruct a malformed or stale cache. After
        // full truncation the marker alone preserves LSN continuity.
        const next_state = readNextState(self.alloc, io, dir) catch |err| switch (err) {
            error.InvalidWal, error.StreamTooLong => null,
            else => return err,
        };
        if (next_state) |state| if (state.log_byte_len == length) return state.next_lsn -| 1;
        var scan: LogScanner = .{ .file = file, .io = io, .length = length };
        var latest: u64 = 0;
        while (try scan.next()) |record| latest = record.lsn;
        var marker = try prepareNextState(io, dir, try std.math.add(u64, latest, 1), length);
        defer marker.deinit(io);
        try marker.replace(io);
        return latest;
    }

    pub fn truncatePrefix(self: *FsStore, namespace: []const u8, keep_from_lsn: u64) !u64 {
        lockAtomic(&self.mutex);
        defer self.mutex.unlock();
        var io_impl = threadedIo();
        defer io_impl.deinit();
        const io = io_impl.io();
        var locked = try LockedNamespace.open(self, io, namespace);
        defer locked.close(io);
        const dir = locked.dir;
        const file = dir.openFile(io, "wal.log", .{}) catch |err| switch (err) {
            error.FileNotFound => return 0,
            else => return err,
        };
        defer file.close(io);
        const length = try file.length(io);
        var scan: LogScanner = .{ .file = file, .io = io, .length = length };
        var removed: u64 = 0;
        var first_kept: u64 = length;
        var latest: u64 = 0;
        while (try scan.next()) |record| {
            if (record.lsn <= latest) return error.InvalidWal;
            latest = record.lsn;
            if (record.lsn < keep_from_lsn) removed += 1 else first_kept = @min(first_kept, record.offset);
        }
        if (removed == 0) return 0;
        const next_lsn = try std.math.add(u64, latest, 1);
        if (first_kept == length) {
            // This marker becomes authoritative when the last record disappears.
            var marker = try prepareNextState(io, dir, next_lsn, 0);
            defer marker.deinit(io);
            try marker.replace(io);
            try dir.deleteFile(io, "wal.log");
        } else {
            var replacement = try dir.createFileAtomic(io, "wal.log", .{ .replace = true });
            defer replacement.deinit(io);
            try copyRange(file, io, first_kept, length, replacement.file);
            try publishReplacement(io, dir, &replacement, next_lsn, length - first_kept, true);
        }
        return removed;
    }

    const vtable: wal_store.WalStore.VTable = .{
        .deinit = erasedDeinit,
        .append = erasedAppend,
        .append_idempotent = erasedAppendIdempotent,
        .append_idempotent_if_latest = erasedAppendIdempotentIfLatest,
        .append_batch_idempotent_if_latest = erasedAppendBatchIdempotentIfLatest,
        .read_from_alloc = erasedReadFromAlloc,
        .latest_lsn = erasedLatestLsn,
        .truncate_prefix = erasedTruncatePrefix,
    };

    fn erasedDeinit(_: Allocator, ptr: *anyopaque) void {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        self.deinit();
    }

    fn erasedAppend(ptr: *anyopaque, namespace: []const u8, timestamp_ns: u64, payload: []const u8) !u64 {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.append(namespace, timestamp_ns, payload);
    }

    fn erasedAppendIdempotent(ptr: *anyopaque, namespace: []const u8, timestamp_ns: u64, payload: []const u8, operation_id: []const u8) !u64 {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.appendIdempotent(namespace, timestamp_ns, payload, operation_id);
    }

    fn erasedAppendBatchIdempotentIfLatest(ptr: *anyopaque, namespace: []const u8, timestamp_ns: u64, payloads: []const []const u8, operation_id: []const u8, expected_latest_lsn: u64) !wal_types.BatchResult {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return self.appendBatchIdempotentIfLatest(namespace, timestamp_ns, payloads, operation_id, expected_latest_lsn);
    }

    fn erasedAppendIdempotentIfLatest(
        ptr: *anyopaque,
        namespace: []const u8,
        timestamp_ns: u64,
        payload: []const u8,
        operation_id: []const u8,
        expected_latest_lsn: u64,
    ) !?u64 {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.appendIdempotentIfLatest(
            namespace,
            timestamp_ns,
            payload,
            operation_id,
            expected_latest_lsn,
        );
    }

    fn erasedReadFromAlloc(ptr: *anyopaque, alloc: Allocator, namespace: []const u8, start_lsn: u64) ![]wal_types.Record {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.readFromAlloc(alloc, namespace, start_lsn);
    }

    fn erasedLatestLsn(ptr: *anyopaque, namespace: []const u8) !u64 {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.latestLsn(namespace);
    }

    fn erasedTruncatePrefix(ptr: *anyopaque, namespace: []const u8, keep_from_lsn: u64) !u64 {
        const self: *FsStore = @ptrCast(@alignCast(ptr));
        return try self.truncatePrefix(namespace, keep_from_lsn);
    }
};

fn threadedIo() std.Io.Threaded {
    return std.Io.Threaded.init(std.heap.page_allocator, .{});
}

fn lockAtomic(mutex: *std.atomic.Mutex) void {
    platform_sync.lockYielding(mutex);
}

fn readFileAlloc(alloc: Allocator, path: []const u8) ![]u8 {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    return try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), path, alloc, .limited(std.math.maxInt(usize)));
}

fn ensureParentDir(path: []const u8) !void {
    const parent = std.fs.path.dirname(path) orelse return;
    var io_impl = threadedIo();
    defer io_impl.deinit();
    try fs_paths.createDirPathPortable(io_impl.io(), parent);
}

const RecordLocation = struct {
    offset: u64,
    lsn: u64,
    timestamp_ns: u64,
    payload_offset: u64,
    payload_len: usize,
    operation_id_offset: u64 = 0,
    operation_id_len: usize = 0,
};

/// The on-disk format is unchanged. Scan only fixed headers and verify every
/// range against the pinned file length; payload size never drives scratch.
const LogScanner = struct {
    file: std.Io.File,
    io: std.Io,
    length: u64,
    offset: u64 = 0,
    buffered_offset: u64 = 0,
    buffered_len: usize = 0,
    buffer: [64 * 1024]u8 = undefined,

    fn read(self: *LogScanner, bytes: []u8, offset: u64) !void {
        if (offset > self.length or bytes.len > self.length - offset) return error.InvalidWal;
        if (offset < self.buffered_offset or offset - self.buffered_offset > self.buffered_len or
            bytes.len > self.buffered_len -| (offset - self.buffered_offset))
        {
            self.buffered_offset = offset;
            self.buffered_len = @intCast(@min(self.length - offset, self.buffer.len));
            try readExact(self.file, self.io, self.buffer[0..self.buffered_len], offset);
        }
        @memcpy(bytes, self.buffer[@intCast(offset - self.buffered_offset)..][0..bytes.len]);
    }
    fn matches(self: *LogScanner, offset: u64, length: usize, wanted: []const u8) !bool {
        if (length != wanted.len) return false;
        var scratch: [4096]u8 = undefined;
        var pos: usize = 0;
        while (pos < length) {
            const n = @min(scratch.len, length - pos);
            try self.read(scratch[0..n], offset + pos);
            if (!std.mem.eql(u8, scratch[0..n], wanted[pos..][0..n])) return false;
            pos += n;
        }
        return true;
    }

    fn verifyReplay(self: *LogScanner, first: RecordLocation, timestamp: u64, payloads: []const []const u8, id: []const u8) !wal_types.BatchResult {
        var record = first;
        for (payloads, 0..) |payload, i| {
            if (i != 0) {
                record = (try self.next()) orelse return error.WalIdempotencyConflict;
                if (!try self.matches(record.operation_id_offset, record.operation_id_len, id)) return error.WalIdempotencyConflict;
            }
            if (record.timestamp_ns != timestamp or !try self.matches(record.payload_offset, record.payload_len, payload)) return error.WalIdempotencyConflict;
        }
        if (try self.next()) |next_record| {
            if (try self.matches(next_record.operation_id_offset, next_record.operation_id_len, id)) return error.WalIdempotencyConflict;
        }
        // A retry acknowledges an operation in the authoritative log. Verify
        // its remaining record boundaries before reporting success.
        while (try self.next() != null) {}
        return .{ .start_lsn = first.lsn, .end_lsn = record.lsn };
    }

    fn next(self: *LogScanner) !?RecordLocation {
        if (self.offset == self.length) return null;
        if (self.offset > self.length or self.length - self.offset < 20) return error.InvalidWal;
        var header: [20]u8 = undefined;
        try self.read(&header, self.offset);
        const tag = std.mem.readInt(u32, header[16..20], .little);
        var record: RecordLocation = .{
            .offset = self.offset,
            .lsn = std.mem.readInt(u64, header[0..8], .little),
            .timestamp_ns = std.mem.readInt(u64, header[8..16], .little),
            .payload_offset = self.offset + 20,
            .payload_len = @intCast(tag & record_codec.idempotent_payload_max),
        };
        if (tag & record_codec.idempotent_record_flag != 0) {
            if (self.length - record.payload_offset < 2) return error.InvalidWal;
            var id_size: [2]u8 = undefined;
            try self.read(&id_size, record.payload_offset);
            record.operation_id_len = std.mem.readInt(u16, &id_size, .little);
            record.operation_id_offset = record.payload_offset + 2;
            if (record.operation_id_len == 0 or record.operation_id_len > self.length - record.operation_id_offset) return error.InvalidWal;
            record.payload_offset = record.operation_id_offset + record.operation_id_len;
        }
        if (record.payload_len > self.length - record.payload_offset) return error.InvalidWal;
        self.offset = record.payload_offset + record.payload_len;
        return record;
    }
};

fn readExact(file: std.Io.File, io: std.Io, bytes: []u8, offset: u64) !void {
    if (try file.readPositionalAll(io, bytes, offset) != bytes.len) return error.InvalidWal;
}

fn copyRange(source: std.Io.File, io: std.Io, start: u64, end: u64, dest: std.Io.File) !void {
    var reader = source.reader(io, &.{});
    reader.size = end;
    try reader.seekTo(start);
    var buffer: [128 * 1024]u8 = undefined;
    var writer = dest.writer(io, &buffer);
    // Both append and prefix truncation copy through EOF on a pinned inode.
    // Use native file-to-file transfer where available and bounded scratch elsewhere.
    var remaining = end - start;
    while (remaining != 0) {
        const count: usize = @intCast(@min(remaining, std.math.maxInt(usize)));
        const limit: std.Io.Limit = if (remaining == count) .unlimited else .limited(count);
        const copied = writer.interface.sendFileAll(&reader, limit) catch |err| switch (err) {
            error.ReadFailed => return reader.err.?,
            error.WriteFailed => return writer.write_file_err orelse writer.err.?,
        };
        if (copied != count) return error.InvalidWal;
        remaining -= copied;
    }
    try writer.flush();
}

fn prepareNextState(io: std.Io, dir: std.Io.Dir, next_lsn: u64, length: u64) !std.Io.File.Atomic {
    var marker = try dir.createFileAtomic(io, "NEXT_LSN", .{ .replace = true });
    errdefer marker.deinit(io);
    var buf: [41]u8 = undefined;
    const contents = try std.fmt.bufPrint(&buf, "{d} {d}", .{ next_lsn, length });
    try marker.file.writePositionalAll(io, contents, 0);
    return marker;
}

fn publishReplacement(io: std.Io, dir: std.Io.Dir, replacement: *std.Io.File.Atomic, next_lsn: u64, length: u64, had_log: bool) !void {
    var marker = try prepareNextState(io, dir, next_lsn, length);
    defer marker.deinit(io);
    if (had_log) {
        // While the old log exists, its length fences the new metadata. Both
        // appending and removing a nonempty prefix change the byte length.
        try marker.replace(io);
        return replacement.replace(io);
    }
    try replacement.replace(io);
    // With a published nonempty log the marker is a cache. Its stale length
    // forces reconstruction, so a cache rename failure must not invite a retry.
    marker.replace(io) catch {};
}

fn logPathAlloc(alloc: Allocator, root_dir: []const u8, namespace: []const u8) ![]u8 {
    return try std.fs.path.join(alloc, &.{ root_dir, namespace, "wal.log" });
}

fn nextLsnPathAlloc(alloc: Allocator, root_dir: []const u8, namespace: []const u8) ![]u8 {
    return try std.fs.path.join(alloc, &.{ root_dir, namespace, "NEXT_LSN" });
}

const LockedNamespace = struct {
    dir: std.Io.Dir,
    lock: std.Io.File,

    fn open(store: *FsStore, io: std.Io, namespace: []const u8) !LockedNamespace {
        const path = try std.fs.path.join(store.alloc, &.{ store.root_dir, namespace });
        defer store.alloc.free(path);
        const cwd = std.Io.Dir.cwd();
        const dir = cwd.openDir(io, if (path.len == 0) "." else path, .{}) catch |err| switch (err) {
            error.FileNotFound => blk: {
                try fs_paths.createDirPathPortable(io, path);
                break :blk try cwd.openDir(io, path, .{});
            },
            else => return err,
        };
        errdefer dir.close(io);
        const lock = try dir.createFile(io, ".wal.lock", .{ .truncate = false, .read = true });
        errdefer lock.close(io);
        try lock.lock(io, .exclusive);
        return .{ .dir = dir, .lock = lock };
    }

    fn close(self: *LockedNamespace, io: std.Io) void {
        self.lock.unlock(io);
        self.lock.close(io);
        self.dir.close(io);
    }
};

const NextState = struct {
    next_lsn: u64,
    log_byte_len: ?u64,
};

fn readNextState(alloc: Allocator, io: std.Io, dir: std.Io.Dir) !?NextState {
    const raw = dir.readFileAlloc(io, "NEXT_LSN", alloc, .limited(4096)) catch |err| switch (err) {
        error.FileNotFound => return null,
        else => return err,
    };
    defer alloc.free(raw);
    var fields = std.mem.tokenizeAny(u8, raw, " \t\r\n");
    const next_lsn = std.fmt.parseInt(u64, fields.next() orelse return error.InvalidWal, 10) catch return error.InvalidWal;
    if (next_lsn == 0) return error.InvalidWal;
    const log_byte_len = if (fields.next()) |value| std.fmt.parseInt(u64, value, 10) catch return error.InvalidWal else null;
    if (fields.next() != null) return error.InvalidWal;
    return .{ .next_lsn = next_lsn, .log_byte_len = log_byte_len };
}

var test_nonce: std.atomic.Value(u64) = .init(0);

fn nowNs() u64 {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    const now = std.Io.Timestamp.now(io_impl.io(), .awake);
    return @intCast(now.toNanoseconds());
}

fn tmpPath(buf: []u8, label: []const u8) [*:0]const u8 {
    const nonce = test_nonce.fetchAdd(1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "/tmp/antfly-serverless-wal-{s}-{d}-{d}\x00", .{
        label,
        nowNs(),
        nonce,
    }) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = threadedIo();
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "fs wal store append and readFromAlloc preserve order and lsn" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "append");
    defer cleanupTmp(path);

    var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
    defer store.deinit();

    try std.testing.expectEqual(@as(u64, 1), try store.append("docs", 100, "one"));
    try std.testing.expectEqual(@as(u64, 2), try store.append("docs", 200, "two"));

    const all = try store.readFromAlloc(std.testing.allocator, "docs", 1);
    defer wal_types.freeRecords(std.testing.allocator, all);
    try std.testing.expectEqual(@as(usize, 2), all.len);
    try std.testing.expectEqual(@as(u64, 1), all[0].lsn);
    try std.testing.expectEqual(@as(u64, 2), all[1].lsn);
    try std.testing.expectEqualStrings("one", all[0].payload);
    try std.testing.expectEqualStrings("two", all[1].payload);

    const tail = try store.readFromAlloc(std.testing.allocator, "docs", 2);
    defer wal_types.freeRecords(std.testing.allocator, tail);
    try std.testing.expectEqual(@as(usize, 1), tail.len);
    try std.testing.expectEqual(@as(u64, 2), tail[0].lsn);
    try std.testing.expectEqualStrings("two", tail[0].payload);
}

test "fs wal store survives reopen" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "reopen");
    defer cleanupTmp(path);

    {
        var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
        defer store.deinit();
        _ = try store.append("docs", 300, "three");
        _ = try store.append("docs", 400, "four");
    }

    {
        var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 3), try store.append("docs", 500, "five"));
        const all = try store.readFromAlloc(std.testing.allocator, "docs", 1);
        defer wal_types.freeRecords(std.testing.allocator, all);
        try std.testing.expectEqual(@as(usize, 3), all.len);
        try std.testing.expectEqualStrings("five", all[2].payload);
    }
}

test "serverless fs wal store idempotent append survives reopen and truncation" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "idempotent-reopen");
    defer cleanupTmp(path);

    {
        var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 1), try store.append("docs", 100, "ordinary"));
        try std.testing.expectEqual(@as(u64, 2), try store.appendIdempotent("docs", 200, "derived", "enrich/1"));
    }
    {
        var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
        defer store.deinit();
        try std.testing.expectEqual(@as(u64, 2), try store.appendIdempotent("docs", 200, "derived", "enrich/1"));
        try std.testing.expectError(error.WalIdempotencyConflict, store.appendIdempotent("docs", 200, "different", "enrich/1"));
        try std.testing.expectEqual(@as(u64, 1), try store.truncatePrefix("docs", 2));
        const records = try store.readFromAlloc(std.testing.allocator, "docs", 1);
        defer wal_types.freeRecords(std.testing.allocator, records);
        try std.testing.expectEqual(@as(usize, 1), records.len);
        try std.testing.expectEqualStrings("enrich/1", records[0].operation_id.?);
        try std.testing.expectEqual(@as(u64, 2), try store.appendIdempotent("docs", 200, "derived", "enrich/1"));
    }
}

test "serverless fs WAL conditional seed batch retries verify every payload and its extent" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    var store = try FsStore.init(a, root);
    defer store.deinit();
    const accepted = try store.appendBatchIdempotentIfLatest("docs", 2, &.{ "a", "b" }, "op", 0);
    try std.testing.expectEqual(accepted, try store.appendBatchIdempotentIfLatest("docs", 2, &.{ "a", "b" }, "op", 0));
    for ([_][]const []const u8{ &.{"a"}, &.{ "a", "changed" }, &.{ "a", "b", "c" } }) |changed|
        try std.testing.expectError(error.WalIdempotencyConflict, store.appendBatchIdempotentIfLatest("docs", 2, changed, "op", 0));
    try std.testing.expectEqual(@as(u64, 2), try store.latestLsn("docs"));
    _ = try store.truncatePrefix("docs", 2);
    try std.testing.expectError(error.VersionConflict, store.appendBatchIdempotentIfLatest("docs", 2, &.{ "a", "b" }, "op", 0));
}

test "serverless fs WAL conditional idempotent append fences a changed latest LSN" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "conditional-idempotent");
    defer cleanupTmp(path);

    var impl = try FsStore.init(std.testing.allocator, std.mem.span(path));
    var store = impl.walStore();
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 1), try store.append("docs", 100, "user-one"));
    try std.testing.expectEqual(
        @as(?u64, null),
        try store.appendIdempotentIfLatest("docs", 101, "stale-derived", "enrich/1", 0),
    );
    try std.testing.expectEqual(
        @as(?u64, 2),
        try store.appendIdempotentIfLatest("docs", 101, "derived", "enrich/1", 1),
    );
    try std.testing.expectEqual(@as(u64, 3), try store.append("docs", 102, "user-two"));
    try std.testing.expectEqual(
        @as(?u64, 2),
        try store.appendIdempotentIfLatest("docs", 101, "derived", "enrich/1", 1),
    );
    try std.testing.expectEqual(
        @as(?u64, null),
        try store.appendIdempotentIfLatest("docs", 103, "stale-derived-two", "enrich/2", 2),
    );
    try std.testing.expectEqual(@as(u64, 3), try store.latestLsn("docs"));
}

test "serverless fs WAL conditional append is atomic across store instances" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "cross-instance-conditional");
    defer cleanupTmp(path);

    var store_a = try FsStore.init(std.testing.allocator, std.mem.span(path));
    defer store_a.deinit();
    var store_b = try FsStore.init(std.testing.allocator, std.mem.span(path));
    defer store_b.deinit();
    try std.testing.expectEqual(@as(u64, 1), try store_a.append("docs", 100, "seed"));

    const Race = struct {
        io: std.Io,
        stores: [2]*FsStore,
        ready_count: std.atomic.Value(u32) = .init(0),
        ready: std.Io.Event = .unset,
        start: std.Io.Event = .unset,
        winners: std.atomic.Value(u32) = .init(0),
        errors: std.atomic.Value(u32) = .init(0),

        fn run(self: *@This(), index: usize) void {
            if (self.ready_count.fetchAdd(1, .release) == 1) self.ready.set(self.io);
            self.start.waitUncancelable(self.io);
            var operation_buf: [128]u8 = undefined;
            const operation_id = @import("../enrichment/operation_id.zig").format(&operation_buf, 1, 1, index, 1) catch {
                _ = self.errors.fetchAdd(1, .monotonic);
                return;
            };
            const payload = if (index == 0) "derived-a" else "derived-b";
            const appended = self.stores[index].appendIdempotentIfLatest(
                "docs",
                101 + @as(u64, @intCast(index)),
                payload,
                operation_id,
                1,
            ) catch {
                _ = self.errors.fetchAdd(1, .monotonic);
                return;
            };
            if (appended != null) _ = self.winners.fetchAdd(1, .monotonic);
        }
    };

    var io_impl = threadedIo();
    defer io_impl.deinit();
    const io = io_impl.io();
    var race = Race{ .io = io, .stores = .{ &store_a, &store_b } };
    var group: std.Io.Group = .init;
    errdefer group.cancel(io);
    group.async(io, Race.run, .{ &race, 0 });
    group.async(io, Race.run, .{ &race, 1 });
    race.ready.waitUncancelable(io);
    race.start.set(io);
    try group.await(io);

    try std.testing.expectEqual(@as(u32, 0), race.errors.load(.monotonic));
    try std.testing.expectEqual(@as(u32, 1), race.winners.load(.monotonic));
    try std.testing.expectEqual(@as(u64, 2), try store_a.latestLsn("docs"));
    const records = try store_a.readFromAlloc(std.testing.allocator, "docs", 1);
    defer wal_types.freeRecords(std.testing.allocator, records);
    try std.testing.expectEqual(@as(usize, 2), records.len);
}

test "fs wal store erased interface works" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "erased");
    defer cleanupTmp(path);

    var fs = try FsStore.init(std.testing.allocator, std.mem.span(path));
    var runtime = fs.walStore();
    defer runtime.deinit();

    try std.testing.expectEqual(@as(u64, 1), try runtime.append("docs", 1000, "payload"));
    const rows = try runtime.readFromAlloc("docs", 1);
    defer wal_types.freeRecords(std.testing.allocator, rows);
    try std.testing.expectEqual(@as(usize, 1), rows.len);
    try std.testing.expectEqualStrings("payload", rows[0].payload);
    try std.testing.expectEqual(@as(u64, 1), try runtime.latestLsn("docs"));
}

test "fs wal store truncates older records while preserving LSN continuity" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf, "truncate");
    defer cleanupTmp(path);

    var store = try FsStore.init(std.testing.allocator, std.mem.span(path));
    defer store.deinit();

    _ = try store.append("docs", 100, "one");
    _ = try store.append("docs", 200, "two");
    _ = try store.append("docs", 300, "three");

    try std.testing.expectEqual(@as(u64, 2), try store.truncatePrefix("docs", 3));

    const tail = try store.readFromAlloc(std.testing.allocator, "docs", 1);
    defer wal_types.freeRecords(std.testing.allocator, tail);
    try std.testing.expectEqual(@as(usize, 1), tail.len);
    try std.testing.expectEqual(@as(u64, 3), tail[0].lsn);
    try std.testing.expectEqualStrings("three", tail[0].payload);
    try std.testing.expectEqual(@as(u64, 3), try store.latestLsn("docs"));
    try std.testing.expectEqual(@as(u64, 4), try store.append("docs", 400, "four"));
}

test "fs wal allocation failure cannot reject a newly published append or truncation" {
    const Fixture = struct {
        const Mode = enum { ordinary, idempotent, conditional, batch, truncate_all, truncate };
        fn run(alloc: Allocator, mode: Mode) !void {
            const a = std.testing.allocator;
            var path_buf: [256]u8 = undefined;
            const root = tmpPath(&path_buf, "publication-memory");
            defer cleanupTmp(root);
            {
                var seed = try FsStore.init(a, std.mem.span(root));
                defer seed.deinit();
                _ = try seed.append("docs", 1, "one");
                _ = try seed.append("docs", 2, "two");
            }
            // Injection covers only operation-owned memory, not seed/verification.
            const result: anyerror!u64 = operation: {
                var store = FsStore.init(alloc, std.mem.span(root)) catch |err| break :operation err;
                defer store.deinit();
                break :operation switch (mode) {
                    .ordinary => store.append("docs", 3, "accepted"),
                    .idempotent => store.appendIdempotent("docs", 3, "accepted", "operation"),
                    .conditional => (store.appendIdempotentIfLatest("docs", 3, "accepted", "operation", 2) catch |err| break :operation err).?,
                    .batch => (store.appendBatchIdempotentIfLatest("docs", 3, &.{ "batch", "accepted" }, "operation", 2) catch |err| break :operation err).end_lsn,
                    .truncate_all => store.truncatePrefix("docs", 3),
                    .truncate => store.truncatePrefix("docs", 2),
                };
            };
            var observer = try FsStore.init(a, std.mem.span(root));
            defer observer.deinit();
            const records = try observer.readFromAlloc(a, "docs", 1);
            defer wal_types.freeRecords(a, records);
            if (result) |value| {
                try std.testing.expectEqual(@as(u64, switch (mode) {
                    .batch => 4,
                    .truncate => 1,
                    .truncate_all => 2,
                    else => 3,
                }), value);
                try std.testing.expectEqual(@as(usize, switch (mode) {
                    .batch => 4,
                    .truncate => 1,
                    .truncate_all => 0,
                    else => 3,
                }), records.len);
                if (records.len != 0) try std.testing.expectEqualStrings(if (mode == .truncate) "two" else "accepted", records[records.len - 1].payload);
                try std.testing.expectEqual(@as(u64, switch (mode) {
                    .batch => 4,
                    .truncate, .truncate_all => 2,
                    else => 3,
                }), try observer.latestLsn("docs"));
            } else |err| {
                try std.testing.expectEqual(error.OutOfMemory, err);
                try std.testing.expectEqual(@as(usize, 2), records.len);
                try std.testing.expectEqualStrings("one", records[0].payload);
                try std.testing.expectEqualStrings("two", records[1].payload);
                try std.testing.expectEqual(@as(u64, 2), try observer.latestLsn("docs"));
                if (mode == .ordinary) try std.testing.expectEqual(@as(u64, 3), try observer.append("docs", 3, "accepted"));
                return err;
            }
        }
    };
    inline for (std.meta.tags(Fixture.Mode)) |mode| {
        try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{mode});
    }
}

test "fs wal streaming scanner rejects malformed records without replacing the log" {
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const root = tmpPath(&path_buf, "streaming-corruption");
    defer cleanupTmp(root);
    var store = try FsStore.init(a, std.mem.span(root));
    defer store.deinit();
    const normal = try record_codec.encodeRecordAlloc(a, 1, 1, "abc");
    defer a.free(normal);
    var id_header: [22]u8 = @splat(0);
    std.mem.writeInt(u32, id_header[16..20], record_codec.idempotent_record_flag, .little);
    var missing_id = id_header;
    std.mem.writeInt(u16, missing_id[20..22], 7, .little);
    const invalid = [_][]const u8{ normal[0..19], normal[0 .. normal.len - 1], id_header[0..20], &id_header, &missing_id };
    const log_path = try logPathAlloc(a, std.mem.span(root), "docs");
    defer a.free(log_path);
    try ensureParentDir(log_path);
    var io_impl = threadedIo();
    defer io_impl.deinit();
    for (invalid) |raw| {
        try std.testing.expectError(error.InvalidWal, record_codec.lastLsn(raw));
        try std.Io.Dir.cwd().writeFile(io_impl.io(), .{ .sub_path = log_path, .data = raw });
        try std.testing.expectError(error.InvalidWal, store.append("docs", 2, "new"));
        const unchanged = try std.Io.Dir.cwd().readFileAlloc(io_impl.io(), log_path, a, .limited(128));
        defer a.free(unchanged);
        try std.testing.expectEqualSlices(u8, raw, unchanged);
    }
}

test "fs wal reconstructs a malformed marker only while the log exists" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    var store = try FsStore.init(a, root);
    defer store.deinit();
    _ = try store.appendIdempotent("docs", 1, "first", "op");
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "docs/NEXT_LSN", .data = "invalid" });
    try std.testing.expectEqual(@as(u64, 1), try store.appendIdempotent("docs", 1, "first", "op"));
    try std.testing.expectEqual(@as(u64, 1), try store.latestLsn("docs"));
    _ = try store.truncatePrefix("docs", 2);
    try tmp.dir.writeFile(std.testing.io, .{ .sub_path = "docs/NEXT_LSN", .data = "invalid" });
    try std.testing.expectError(error.InvalidWal, store.latestLsn("docs"));
    try std.testing.expectError(error.InvalidWal, store.append("docs", 2, "next"));
}

test "fs wal retries reject a malformed suffix beyond the replayed operation" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(root);
    var store = try FsStore.init(a, root);
    defer store.deinit();
    _ = try store.appendIdempotent("docs", 1, "first", "op");
    _ = try store.append("docs", 2, "second");
    const log = try tmp.dir.openFile(std.testing.io, "docs/wal.log", .{ .mode = .read_write });
    defer log.close(std.testing.io);
    const length = try log.length(std.testing.io);
    try log.writePositionalAll(std.testing.io, "short", length);
    try std.testing.expectError(error.InvalidWal, store.appendIdempotent("docs", 1, "first", "op"));
    try std.testing.expectError(error.InvalidWal, store.appendIdempotentIfLatest("docs", 1, "first", "op", 0));
    try std.testing.expectError(error.InvalidWal, store.appendBatchIdempotentIfLatest("docs", 1, &.{"first"}, "op", 0));
    try std.testing.expectEqual(length + 5, try log.length(std.testing.io));
}

test "fs wal streaming operations keep heap independent of existing log size" {
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const root = tmpPath(&path_buf, "streaming-memory");
    defer cleanupTmp(root);
    const large = try a.alloc(u8, 1024 * 1024);
    defer a.free(large);
    for (large, 0..) |*byte, i| byte.* = @intCast(i % 251);
    {
        var seed = try FsStore.init(a, std.mem.span(root));
        defer seed.deinit();
        try std.testing.expectEqual(@as(u64, 1), try seed.append("docs", 1, large));
        try std.testing.expectEqual(@as(u64, 2), try seed.appendIdempotent("docs", 2, large, "large-operation"));
    }
    var scratch: [16 * 1024]u8 = undefined;
    var budget = std.heap.FixedBufferAllocator.init(&scratch);
    {
        var store = try FsStore.init(budget.allocator(), std.mem.span(root));
        defer store.deinit();
        // Duplicate comparison streams even a payload exceeding this budget.
        try std.testing.expectEqual(@as(u64, 2), try store.appendIdempotent("docs", 2, large, "large-operation"));
        large[0] ^= 1;
        try std.testing.expectError(error.WalIdempotencyConflict, store.appendIdempotent("docs", 2, large, "large-operation"));
        large[0] ^= 1;
        try std.testing.expectEqual(@as(u64, 3), try store.append("docs", 3, "tail"));
        const next_path = try nextLsnPathAlloc(a, std.mem.span(root), "docs");
        defer a.free(next_path);
        // Force legacy/stale sidecar recovery through the complete log scanner.
        try std.Io.Dir.cwd().writeFile(std.testing.io, .{ .sub_path = next_path, .data = "1" });
        try std.testing.expectEqual(@as(u64, 3), try store.latestLsn("docs"));
        try std.testing.expectEqual(@as(u64, 1), try store.truncatePrefix("docs", 2));
        const retained = try store.readFromAlloc(a, "docs", 1);
        defer wal_types.freeRecords(a, retained);
        try std.testing.expectEqual(@as(usize, 2), retained.len);
        try std.testing.expectEqualStrings("large-operation", retained[0].operation_id.?);
        try std.testing.expectEqualSlices(u8, large, retained[0].payload);
        try std.testing.expectEqualStrings("tail", retained[1].payload);
        try std.testing.expectEqual(@as(u64, 2), try store.truncatePrefix("docs", 4));
        try std.testing.expectEqual(@as(u64, 3), try store.latestLsn("docs"));
        try std.testing.expectEqual(@as(u64, 4), try store.append("docs", 4, "after-truncate"));
        try std.testing.expectError(error.OutOfMemory, store.append("docs", 5, large));
        try std.testing.expectEqual(@as(u64, 4), try store.latestLsn("docs"));
    }
}

test "fs wal marker replacement failure leaves an existing log unchanged" {
    const io = std.testing.io;
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(path);
    var store = try FsStore.init(a, path);
    defer store.deinit();
    _ = try store.append("docs", 1, "first");
    // A directory at the sidecar path makes its atomic replacement fail.
    try tmp.dir.deleteFile(io, "docs/NEXT_LSN");
    try tmp.dir.createDir(io, "docs/NEXT_LSN", .default_dir);
    if (store.append("docs", 2, "second")) |_| return error.TestUnexpectedResult else |_| {}
    const records = try store.readFromAlloc(a, "docs", 1);
    defer wal_types.freeRecords(a, records);
    try std.testing.expectEqual(@as(usize, 1), records.len);
    try std.testing.expectEqualStrings("first", records[0].payload);
    try tmp.dir.deleteDir(io, "docs/NEXT_LSN");
    try std.testing.expectEqual(@as(u64, 1), try store.latestLsn("docs"));
    try std.testing.expectEqual(@as(u64, 2), try store.append("docs", 2, "second"));
}
