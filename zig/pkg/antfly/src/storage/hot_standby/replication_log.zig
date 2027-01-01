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

//! Durable HA replication record log.
//!
//! This layer stores versioned HA replication records inside the generic storage
//! WAL and enforces that the record envelope LSN matches the durable WAL LSN.
//! Later streaming, slot, base-backup catch-up, and standby receive/apply paths
//! should use this API instead of appending raw bytes directly.

const std = @import("std");
const Allocator = std.mem.Allocator;
const replication_record = @import("antfly_local_sources").storage_db_replication_record;
const wal_mod = @import("../wal_runtime.zig");

var test_path_counter: u64 = 0;

pub const OpenOptions = struct {
    wal_options: wal_mod.WalOptions = .{},

    /// The progress or slot WAL protects the replay authority for this log.
    /// Allow independent keyrings, but never a partially enrolled pair.
    pub fn requireCompanion(self: OpenOptions, companion: wal_mod.WalOptions) !void {
        if ((self.wal_options.directory_keyring != null) != (companion.directory_keyring != null))
            return error.LsmDirectoryKeyRequired;
    }
};

pub const Entry = struct {
    wal_lsn: u64,
    encoded: []const u8,
    record: replication_record.RecordView,

    pub fn deinit(self: *Entry, alloc: Allocator) void {
        alloc.free(self.encoded);
        self.* = undefined;
    }
};

pub const ReplicationLog = struct {
    wal: wal_mod.WAL,
    directory_store_id: ?[16]u8,

    pub fn open(path: [*:0]const u8, options: OpenOptions) !ReplicationLog {
        var wal = try wal_mod.WAL.open(path, options.wal_options);
        errdefer wal.close();
        const id = try wal.directoryStoreId();
        if (options.wal_options.directory_keyring != null and id == null) return error.LsmDirectoryKeyRequired;
        return .{ .wal = wal, .directory_store_id = id };
    }

    pub fn close(self: *ReplicationLog) void {
        self.wal.close();
        self.* = undefined;
    }

    pub fn lastLsn(self: *const ReplicationLog) u64 {
        return self.wal.lastLsn();
    }

    pub fn nextLsn(self: *const ReplicationLog) u64 {
        return self.lastLsn() + 1;
    }

    pub fn append(self: *ReplicationLog, alloc: Allocator, record: replication_record.Record) !u64 {
        const expected_lsn = self.nextLsn();
        if (record.lsn != expected_lsn) return error.UnexpectedRecordLsn;
        if (record.previous_lsn != expected_lsn - 1) return error.UnexpectedPreviousLsn;

        const encoded = try replication_record.encodeAlloc(alloc, record);
        defer alloc.free(encoded);

        const wal_lsn = try self.wal.append(encoded);
        if (wal_lsn != record.lsn) return error.WalLsnMismatch;
        return wal_lsn;
    }

    pub fn bootstrapAt(self: *ReplicationLog, alloc: Allocator, record: replication_record.Record) !u64 {
        if (self.lastLsn() != 0) return error.ReplicationLogNotEmpty;
        if (record.lsn == 0) return error.InvalidBootstrapLsn;
        if (record.previous_lsn != record.lsn - 1) return error.UnexpectedPreviousLsn;

        const encoded = try replication_record.encodeAlloc(alloc, record);
        defer alloc.free(encoded);
        return wal_mod.appendAt(&self.wal, record.lsn, encoded);
    }

    /// Traverse validated records without owning the whole retained history.
    /// Slices in a record are borrowed only for the duration of its callback.
    pub fn visitRecords(
        self: *ReplicationLog,
        context: anytype,
        comptime visit: fn (@TypeOf(context), replication_record.RecordView) anyerror!void,
    ) !void {
        const Adapter = struct {
            fn step(state: @TypeOf(context), entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
                try visit(state, try decodeAt(entry.lsn, entry.data));
                return .@"continue";
            }
        };
        try self.wal.iterateFromStreamingWithContext(1, context, Adapter.step);
    }

    pub fn iterateFrom(self: *ReplicationLog, alloc: Allocator, from_lsn: u64) ![]Entry {
        const wal_entries = try self.wal.iterateFrom(alloc, from_lsn);
        defer alloc.free(wal_entries);
        errdefer for (wal_entries) |entry| alloc.free(entry.data);

        const results = try alloc.alloc(Entry, wal_entries.len);
        errdefer alloc.free(results);
        for (wal_entries, results) |entry, *result| {
            result.* = .{
                .wal_lsn = entry.lsn,
                .encoded = entry.data,
                .record = try decodeAt(entry.lsn, entry.data),
            };
        }
        return results;
    }

    pub fn entryAt(self: *ReplicationLog, alloc: Allocator, lsn: u64) !?Entry {
        const wal_entry = (try self.wal.readAt(alloc, lsn)) orelse return null;
        errdefer alloc.free(wal_entry.data);
        const decoded = try decodeAt(wal_entry.lsn, wal_entry.data);
        return .{
            .wal_lsn = wal_entry.lsn,
            .encoded = wal_entry.data,
            .record = decoded,
        };
    }

    pub fn encodedByteCount(self: *ReplicationLog, from_lsn: u64, to_lsn: u64) !u64 {
        if (from_lsn == 0 or to_lsn < from_lsn) return 0;
        var context = EncodedByteCountContext{ .to_lsn = to_lsn };
        try self.wal.iterateFromStreamingWithContext(from_lsn, &context, countEncodedBytes);
        return context.total;
    }

    pub fn requireNoPendingArtifactJournal(self: *ReplicationLog, alloc: Allocator, from_lsn: u64, to_lsn: u64) !void {
        const Context = struct {
            alloc: Allocator,
            to_lsn: u64,

            fn visit(context: *@This(), entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
                if (entry.lsn > context.to_lsn) return .stop;
                if (try journalVersion(context.alloc, try decodeAt(entry.lsn, entry.data)) != 0)
                    return error.PendingArtifactJournal;
                return .@"continue";
            }
        };
        var context: Context = .{ .alloc = alloc, .to_lsn = to_lsn };
        try self.wal.iterateFromStreamingWithContext(from_lsn, &context, Context.visit);
    }

    pub fn retainedAgeNs(self: *ReplicationLog, from_lsn: u64, to_lsn: u64) !u64 {
        if (from_lsn == 0 or to_lsn < from_lsn) return 0;
        var context = RetainedAgeContext{ .to_lsn = to_lsn };
        try self.wal.iterateFromStreamingWithContext(from_lsn, &context, scanRetainedAge);
        if (!context.has_timestamp) return 0;
        return @intCast(context.max_timestamp_ns - context.min_timestamp_ns);
    }

    pub fn truncate(self: *ReplicationLog, up_to_lsn: u64) !void {
        try self.wal.truncate(up_to_lsn);
    }

    pub fn truncateAfter(self: *ReplicationLog, keep_lsn: u64) !void {
        try self.wal.truncateAfter(keep_lsn);
    }
};

pub fn journalVersion(alloc: Allocator, record: replication_record.RecordView) !u32 {
    const replication_effects = @import("antfly_local_sources").storage_db_replication_effects;
    if (record.kind == .derived_effect and record.payload_codec == .binary and replication_effects.primary_effect.isStatementEffect(record.payload))
        return replication_effects.context_statement_audience_intent_version;
    if (record.kind != .batch_mutation or record.payload_codec != .json) return 0;
    const version = replication_effects.batchMutationEnvelopeVersion(alloc, record.payload) catch |err| switch (err) {
        error.OutOfMemory => return err,
        // Full record validation remains the responsibility of the decoder.
        else => return 0,
    };
    return if (version >= replication_effects.first_artifact_journal_format) version else 0;
}

fn decodeAt(lsn: u64, data: []const u8) !replication_record.RecordView {
    const decoded = try replication_record.decode(data);
    if (decoded.lsn != lsn) return error.RecordWalLsnMismatch;
    if (lsn == 0 or decoded.previous_lsn != lsn - 1) return error.RecordPreviousLsnMismatch;
    return decoded;
}

const EncodedByteCountContext = struct {
    to_lsn: u64,
    total: u64 = 0,
};

const RetainedAgeContext = struct {
    to_lsn: u64,
    min_timestamp_ns: i64 = std.math.maxInt(i64),
    max_timestamp_ns: i64 = std.math.minInt(i64),
    has_timestamp: bool = false,
};

fn countEncodedBytes(context: *EncodedByteCountContext, entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
    if (entry.lsn > context.to_lsn) return .stop;
    _ = try decodeAt(entry.lsn, entry.data);
    context.total += @intCast(entry.data.len);
    return .@"continue";
}

fn scanRetainedAge(context: *RetainedAgeContext, entry: wal_mod.WalEntry) !wal_mod.WAL.ScanAction {
    if (entry.lsn > context.to_lsn) return .stop;
    const decoded = try decodeAt(entry.lsn, entry.data);
    if (decoded.commit_timestamp_ns > 0) {
        context.has_timestamp = true;
        context.min_timestamp_ns = @min(context.min_timestamp_ns, decoded.commit_timestamp_ns);
        context.max_timestamp_ns = @max(context.max_timestamp_ns, decoded.commit_timestamp_ns);
    }
    return .@"continue";
}

pub fn freeEntries(alloc: Allocator, entries: []Entry) void {
    for (entries) |*entry| entry.deinit(alloc);
    alloc.free(entries);
}

fn testPath(alloc: Allocator, comptime name: []const u8) ![:0]u8 {
    const nonce = @atomicRmw(u64, &test_path_counter, .Add, 1, .seq_cst);
    const raw = try std.fmt.allocPrint(
        alloc,
        ".zig-cache/tmp/ha-replication-log-" ++ name ++ "-{d}-{d}",
        .{ std.testing.random_seed, nonce },
    );
    defer alloc.free(raw);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), raw) catch {};
    return try alloc.dupeSentinel(u8, raw, 0);
}

fn baseRecord(lsn: u64, payload: []const u8) replication_record.Record {
    return .{
        .kind = .batch_mutation,
        .cluster_id = 100,
        .table_id = 10,
        .shard_id = 20,
        .timeline_id = 1,
        .epoch = 1,
        .lsn = lsn,
        .previous_lsn = lsn - 1,
        .payload = payload,
    };
}

test "storage.hot_standby replication log appends and iterates records in wal order" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "append-iterate");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    try std.testing.expectEqual(@as(u64, 1), log.nextLsn());
    try std.testing.expectEqual(@as(u64, 1), try log.append(alloc, baseRecord(1, "one")));
    try std.testing.expectEqual(@as(u64, 2), try log.append(alloc, baseRecord(2, "two")));

    const entries = try log.iterateFrom(alloc, 1);
    defer freeEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 2), entries.len);
    try std.testing.expectEqual(@as(u64, 1), entries[0].wal_lsn);
    try std.testing.expectEqual(@as(u64, 1), entries[0].record.lsn);
    try std.testing.expectEqualStrings("one", entries[0].record.payload);
    try std.testing.expectEqual(@as(u64, 2), entries[1].wal_lsn);
    try std.testing.expectEqual(@as(u64, 2), entries[1].record.lsn);
    try std.testing.expectEqualStrings("two", entries[1].record.payload);

    const Trial = struct {
        fn scan(a: Allocator, source: *ReplicationLog) !void {
            const records = try source.iterateFrom(a, 1);
            defer freeEntries(a, records);
            try std.testing.expectEqual(@as(usize, 2), records.len);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Trial.scan, .{&log});
}

test "storage.hot_standby replication log reads retained entries by exact lsn" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "entry-at");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    _ = try log.append(alloc, baseRecord(1, "one"));
    _ = try log.append(alloc, baseRecord(2, "two"));

    var entry = (try log.entryAt(alloc, 2)) orelse return error.TestExpectedEqual;
    defer entry.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 2), entry.wal_lsn);
    try std.testing.expectEqual(@as(u64, 2), entry.record.lsn);
    try std.testing.expectEqualStrings("two", entry.record.payload);

    try log.truncate(1);
    try std.testing.expect((try log.entryAt(alloc, 1)) == null);
}

test "storage.hot_standby replication log survives reopen and keeps next lsn" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "reopen");
    defer alloc.free(path);

    {
        var log = try ReplicationLog.open(path.ptr, .{});
        defer log.close();
        _ = try log.append(alloc, baseRecord(1, "before"));
    }

    {
        var reopened = try ReplicationLog.open(path.ptr, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 1), reopened.lastLsn());
        try std.testing.expectEqual(@as(u64, 2), reopened.nextLsn());
        _ = try reopened.append(alloc, baseRecord(2, "after"));

        const entries = try reopened.iterateFrom(alloc, 2);
        defer freeEntries(alloc, entries);
        try std.testing.expectEqual(@as(usize, 1), entries.len);
        try std.testing.expectEqualStrings("after", entries[0].record.payload);
    }
}

test "storage.hot_standby replication log rejects non-contiguous records" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "contiguous");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    try std.testing.expectError(error.UnexpectedRecordLsn, log.append(alloc, baseRecord(2, "gap")));
    var bad_previous = baseRecord(1, "bad-prev");
    bad_previous.previous_lsn = 9;
    try std.testing.expectError(error.UnexpectedPreviousLsn, log.append(alloc, bad_previous));
}

test "storage.hot_standby replication log validates continuity at the LSN boundary" {
    const a = std.testing.allocator;
    const last = std.math.maxInt(u64);
    var record = baseRecord(last, "last");
    const valid = try replication_record.encodeAlloc(a, record);
    defer a.free(valid);
    try std.testing.expectEqual(last - 1, (try decodeAt(last, valid)).previous_lsn);
    try std.testing.expectError(error.RecordWalLsnMismatch, decodeAt(last - 1, valid));
    record.previous_lsn = last;
    const invalid = try replication_record.encodeAlloc(a, record);
    defer a.free(invalid);
    try std.testing.expectError(error.RecordPreviousLsnMismatch, decodeAt(last, invalid));
}

test "storage.hot_standby replication log detects corrupt durable entries" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "corrupt");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    var corrupt: [replication_record.header_size]u8 = undefined;
    @memset(&corrupt, 'x');
    _ = try log.wal.append(&corrupt);
    try std.testing.expectError(error.InvalidMagic, log.iterateFrom(alloc, 1));
}

test "storage.hot_standby replication log truncates acknowledged entries" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "truncate");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    _ = try log.append(alloc, baseRecord(1, "one"));
    _ = try log.append(alloc, baseRecord(2, "two"));
    _ = try log.append(alloc, baseRecord(3, "three"));
    try log.truncate(2);

    const entries = try log.iterateFrom(alloc, 1);
    defer freeEntries(alloc, entries);
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(@as(u64, 3), entries[0].record.lsn);
    try std.testing.expectEqualStrings("three", entries[0].record.payload);
}

test "storage.hot_standby replication log counts encoded retained bytes without materializing entries" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "encoded-byte-count");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    _ = try log.append(alloc, baseRecord(1, "one"));
    _ = try log.append(alloc, baseRecord(2, "two"));
    _ = try log.append(alloc, baseRecord(3, "three"));

    const entries = try log.iterateFrom(alloc, 2);
    defer freeEntries(alloc, entries);
    var expected: u64 = 0;
    for (entries) |entry| {
        if (entry.wal_lsn <= 3) expected += @intCast(entry.encoded.len);
    }

    try std.testing.expectEqual(expected, try log.encodedByteCount(2, 3));
    try std.testing.expectEqual(@as(u64, 0), try log.encodedByteCount(4, 3));
    try std.testing.expectEqual(@as(u64, 0), try log.encodedByteCount(0, 3));
}

test "storage.hot_standby replication log computes retained age from record timestamps" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "retained-age");
    defer alloc.free(path);

    var log = try ReplicationLog.open(path.ptr, .{});
    defer log.close();

    var first = baseRecord(1, "one");
    first.commit_timestamp_ns = 100;
    var second = baseRecord(2, "two");
    second.commit_timestamp_ns = 250;
    var third = baseRecord(3, "three");
    third.commit_timestamp_ns = 500;
    _ = try log.append(alloc, first);
    _ = try log.append(alloc, second);
    _ = try log.append(alloc, third);

    try std.testing.expectEqual(@as(u64, 400), try log.retainedAgeNs(1, 3));
    try std.testing.expectEqual(@as(u64, 250), try log.retainedAgeNs(2, 3));
    try std.testing.expectEqual(@as(u64, 0), try log.retainedAgeNs(4, 3));
}

test "storage.hot_standby replication log truncates divergent suffix and reuses next lsn" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "truncate-suffix");
    defer alloc.free(path);

    {
        var log = try ReplicationLog.open(path.ptr, .{});
        defer log.close();

        _ = try log.append(alloc, baseRecord(1, "one"));
        _ = try log.append(alloc, baseRecord(2, "two"));
        _ = try log.append(alloc, baseRecord(3, "divergent-three"));
        _ = try log.append(alloc, baseRecord(4, "divergent-four"));
        try std.testing.expectEqual(@as(u64, 4), log.lastLsn());

        try log.truncateAfter(2);
        try std.testing.expectEqual(@as(u64, 2), log.lastLsn());
        try std.testing.expect((try log.entryAt(alloc, 3)) == null);
        try std.testing.expectEqual(@as(u64, 3), try log.append(alloc, baseRecord(3, "new-three")));
    }

    {
        var reopened = try ReplicationLog.open(path.ptr, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 3), reopened.lastLsn());
        try std.testing.expectEqual(@as(u64, 4), reopened.nextLsn());

        const entries = try reopened.iterateFrom(alloc, 1);
        defer freeEntries(alloc, entries);
        try std.testing.expectEqual(@as(usize, 3), entries.len);
        try std.testing.expectEqualStrings("one", entries[0].record.payload);
        try std.testing.expectEqualStrings("two", entries[1].record.payload);
        try std.testing.expectEqualStrings("new-three", entries[2].record.payload);
    }
}

test "storage.hot_standby replication log bootstraps an empty log at a checkpoint lsn" {
    const alloc = std.testing.allocator;
    const path = try testPath(alloc, "bootstrap");
    defer alloc.free(path);

    {
        var log = try ReplicationLog.open(path.ptr, .{});
        defer log.close();
        var record = baseRecord(10, "checkpoint");
        record.kind = .checkpoint;
        try std.testing.expectEqual(@as(u64, 10), try log.bootstrapAt(alloc, record));
        try std.testing.expectEqual(@as(u64, 11), log.nextLsn());
        try std.testing.expectError(error.ReplicationLogNotEmpty, log.bootstrapAt(alloc, record));
    }

    {
        var reopened = try ReplicationLog.open(path.ptr, .{});
        defer reopened.close();
        try std.testing.expectEqual(@as(u64, 10), reopened.lastLsn());
        try std.testing.expectEqual(@as(u64, 11), reopened.nextLsn());
        const entries = try reopened.iterateFrom(alloc, 1);
        defer freeEntries(alloc, entries);
        try std.testing.expectEqual(@as(usize, 1), entries.len);
        try std.testing.expectEqual(@as(u64, 10), entries[0].record.lsn);
        try std.testing.expectEqual(replication_record.RecordKind.checkpoint, entries[0].record.kind);
    }
}
