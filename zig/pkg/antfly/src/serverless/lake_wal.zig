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

//! Lake transactions over the shared indexed object WAL. This adapter owns CDC
//! admission policy, not a separate append/receipt/retention storage protocol.
const std = @import("std");
const objectstore = @import("objectstore");
const catalog = @import("antfly_local_sources").serverless_external_source_mod.lake_catalog;
const ObjectWal = @import("wal/object_store.zig").ObjectStore;
const IndexedWal = @import("wal/indexed_object_store.zig").IndexedObjectStore;
const A = std.mem.Allocator;
const namespace = "lake-transactions";
/// Admission bounds writes ahead of catalog commit, not replay from an older
/// searchable publication. Committed history can legitimately exceed this gap.
pub const max_pending = 64;
const replay_bytes = 32 * 1024 * 1024;
// The shared reader charges encoded bytes, payloads and Record descriptors.
// Derive the record guard from that budget rather than the ingestion window.
const replay_records = replay_bytes / @sizeOf(@import("wal/types.zig").Record);
pub const Record = struct { lsn: u64, payload: []const u8, operation_id: []const u8, previous: ?[]const u8 = null };
pub const Head = struct { lsn: u64, key: []const u8, captured: IndexedWal.CapturedHead };
pub const Range = struct { lsn: u64, records: []const Record };
pub const Store = struct {
    client: objectstore.Client,
    bucket: []const u8,
    prefix: []const u8,
    context: catalog.types.Context = .{},
    native_owner: ?[16]u8 = null,

    pub fn open(self: *const Store, a: A, initialize: bool) !ObjectWal {
        try self.context.ensureActive();
        var client = self.client;
        client.allocator = a;
        var wal: ObjectWal = init: {
            const bucket = try a.dupe(u8, self.bucket);
            errdefer a.free(bucket);
            break :init .{
                .alloc = a,
                .client = client,
                .owns_client = false,
                .bucket = bucket,
                .prefix = try a.dupe(u8, self.prefix),
                .cancellation = catalog.types.contextCancellation(&self.context),
            };
        };
        errdefer wal.deinit();
        // Unmarked, nonempty prefixes fail closed. Pre-release lake state must
        // be exported/rebuilt into a fresh incarnation, never silently hidden.
        try wal.enableIndexed(.{ .read_state = true, .packed_pages = true, .managed_collection = true, .initialize = initialize });
        wal.indexed.?.native_owner = self.native_owner;
        try self.context.ensureActive();
        return wal;
    }
    pub fn collectionNamespace(_: Store) []const u8 {
        return namespace;
    }
    pub fn watermark(self: Store, a: A) !u64 {
        var wal = try self.open(a, false);
        defer wal.deinit();
        return wal.indexed.?.latestLsn(namespace);
    }
    pub fn latest(self: Store, a: A) !?Record {
        var wal = try self.open(a, false);
        defer wal.deinit();
        const cut = try wal.indexed.?.captureRead(namespace);
        if (cut.snapshot.latest_lsn < cut.snapshot.first_lsn) return null;
        const rows = try wal.indexed.?.readCapturedRangeAlloc(a, namespace, cut, .{ .start_lsn = cut.snapshot.latest_lsn, .end_lsn = cut.snapshot.latest_lsn, .max_records = 1, .max_bytes = 32 * 1024 * 1024, .cancellation = catalog.types.contextCancellation(&self.context) });
        const records = try adaptRows(a, rows);
        defer a.free(records);
        return records[0];
    }
    fn adapt(row: @import("wal/types.zig").Record) !Record {
        return .{ .lsn = row.lsn, .payload = row.payload, .operation_id = row.operation_id orelse return error.InvalidWal };
    }
    fn adaptRows(a: A, rows: []@import("wal/types.zig").Record) ![]Record {
        defer a.free(rows);
        errdefer for (rows) |row| {
            a.free(row.payload);
            if (row.operation_id) |id| a.free(id);
        };
        const records = try a.alloc(Record, rows.len);
        errdefer a.free(records);
        for (rows, records) |row, *out| out.* = try adapt(row);
        return records;
    }
    pub fn find(self: Store, a: A, id: []const u8, payload: []const u8) !?u64 {
        var wal = try self.open(a, false);
        defer wal.deinit();
        return wal.indexed.?.findIdempotent(namespace, 0, payload, id);
    }
    /// One format check and one HEAD/receipt observation for the whole CDC
    /// admission. The Store (and its cancellation context) must outlive it.
    pub fn beginAdmission(self: *const Store, a: A, id: []const u8, payload: []const u8) !Admission {
        var wal = try self.open(a, false);
        errdefer wal.deinit();
        const observation = try wal.indexed.?.beginAdmission(namespace, 0, payload, id);
        return .{ .wal = wal, .observation = observation, .context = &self.context };
    }
    pub const Admission = struct {
        wal: ObjectWal,
        observation: IndexedWal.Admission,
        context: *const catalog.types.Context,
        pub fn deinit(self: *@This()) void {
            self.observation.deinit();
            self.wal.deinit();
        }
        pub fn latest(self: *@This(), a: A) !?Record {
            const cut = self.observation.captured;
            if (cut.snapshot.latest_lsn < cut.snapshot.first_lsn) return null;
            const rows = try self.wal.indexed.?.readCapturedRangeAlloc(a, namespace, cut, .{ .start_lsn = cut.snapshot.latest_lsn, .end_lsn = cut.snapshot.latest_lsn, .max_records = 1, .max_bytes = 32 * 1024 * 1024, .cancellation = catalog.types.contextCancellation(self.context) });
            const records = try Store.adaptRows(a, rows);
            defer a.free(records);
            return records[0];
        }
        pub fn append(self: *@This(), covered_lsn: u64) !u64 {
            if (self.observation.accepted) |accepted| return accepted;
            try self.context.ensureActive();
            const latest_lsn = self.observation.captured.snapshot.latest_lsn;
            if (covered_lsn > latest_lsn) return error.LakeWalCoverageGap;
            if (latest_lsn - covered_lsn >= max_pending) return error.LakeIngestionBackpressure;
            const indexed = self.wal.indexed.?;
            indexed.max_new_lsn = std.math.add(u64, covered_lsn, max_pending) catch return error.InvalidWal;
            try self.wal.initializeIndexed();
            return (self.observation.append() catch |err| {
                // A lost ACK may follow the atomic HEAD CAS. Reconcile only
                // that exceptional path against a fresh durable receipt.
                if (try indexed.findIdempotent(namespace, 0, self.observation.payload, self.observation.operation_id)) |accepted| return accepted;
                return switch (err) {
                    error.PublicationLagExceeded => error.LakeIngestionBackpressure,
                    else => err,
                };
            }) orelse error.LakeCheckpointConflict;
        }
    };
    pub fn append(self: Store, a: A, id: []const u8, payload: []const u8, expected_lsn: u64, covered_lsn: u64) !u64 {
        var admission = try self.beginAdmission(a, id, payload);
        defer admission.deinit();
        if (admission.observation.accepted) |accepted| return accepted;
        if (admission.observation.captured.snapshot.latest_lsn != expected_lsn) return error.LakeCheckpointConflict;
        return admission.append(covered_lsn);
    }
    pub fn pin(self: Store, a: A, cut: u64) !?Head {
        var wal = try self.open(a, false);
        defer wal.deinit();
        const captured = try wal.indexed.?.captureRead(namespace);
        const snapshot = captured.snapshot;
        if (cut < snapshot.first_lsn - 1) return error.LakeOverlayCoverageUnavailable;
        if (snapshot.latest_lsn < cut) return error.LakeWalCoverageGap;
        if (snapshot.latest_lsn == 0) return null;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(&captured.scope);
        hash.update(&snapshot.identity);
        const identity = hash.finalResult();
        return .{ .lsn = snapshot.latest_lsn, .key = try a.dupe(u8, &std.fmt.bytesToHex(identity, .lower)), .captured = captured };
    }
    pub fn range(self: Store, a: A, cut: u64) !Range {
        return self.rangePinned(a, cut, try self.pin(a, cut));
    }
    pub fn rangePinned(self: Store, a: A, cut: u64, head: ?Head) !Range {
        const pinned = head orelse return .{ .lsn = cut, .records = &.{} };
        if (pinned.lsn < cut) return error.LakeOverlayCoverageUnavailable;
        if (pinned.lsn - cut > replay_records) return error.LakeOverlayTooLarge;
        if (cut == pinned.lsn) return .{ .lsn = cut, .records = &.{} };
        var wal = try self.open(a, false);
        defer wal.deinit();
        const rows = wal.indexed.?.readCapturedRangeAlloc(a, namespace, pinned.captured, .{ .start_lsn = cut + 1, .end_lsn = pinned.lsn, .max_records = replay_records, .max_bytes = replay_bytes, .cancellation = catalog.types.contextCancellation(&self.context) }) catch |err| switch (err) {
            error.WalSnapshotExpired => return error.LakeOverlayCoverageUnavailable,
            error.WalReadBudgetExceeded => return error.LakeOverlayTooLarge,
            else => return err,
        };
        return .{ .lsn = pinned.lsn, .records = try adaptRows(a, rows) };
    }
    pub fn rangeAfterHead(self: Store, a: A, previous: Head, head: Head) !?Range {
        if (!std.mem.eql(u8, &previous.captured.scope, &head.captured.scope)) return null;
        if (previous.lsn == head.lsn) return if (std.mem.eql(u8, previous.key, head.key)) .{ .lsn = head.lsn, .records = &.{} } else null;
        const snapshot = head.captured.snapshot;
        // One shared authenticated parent proves incremental replay. Larger
        // jumps use a bounded full suffix rather than trusting equal LSNs.
        if (snapshot.parent_lsn != previous.lsn or snapshot.parent_identity == null or !std.mem.eql(u8, &snapshot.parent_identity.?, &previous.captured.snapshot.identity)) return null;
        return try self.rangePinned(a, previous.lsn, head);
    }
    pub fn gcFloor(self: Store, a: A) !u64 {
        var wal = try self.open(a, false);
        defer wal.deinit();
        return (try wal.indexed.?.readSnapshot(namespace)).first_lsn - 1;
    }
    pub fn retainedCut(self: Store, a: A, cut: u64, now_ms: u64, anchors: *std.ArrayList([]const u8)) !u64 {
        var opened = try self.open(a, false);
        defer opened.deinit();
        const live = try opened.indexed.?.captureRead(namespace);
        if (live.head.retention_pins) |pins| for (pins) |entry| {
            if (entry) |saved_pin| if (saved_pin.retired != true and saved_pin.expires_ms > now_ms) {
                if (saved_pin.snapshot) |snapshot| try anchors.append(a, try std.fmt.allocPrint(a, "{d}", .{snapshot}));
            };
        };
        return live.head.retentionCut(cut, now_ms);
    }
    pub fn pinRetention(self: Store, a: A, owner: [16]u8, through: u64, snapshot: ?i64, expires_ms: u64) !void {
        try self.context.ensureActive();
        var opened = try self.open(a, true);
        defer opened.deinit();
        const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        try opened.indexed.?.pinRetention(namespace, .{ .owner = owner, .through = through, .snapshot = snapshot, .expires_ms = expires_ms }, now);
    }
    pub fn retireRetentionPin(self: Store, a: A, owner: [16]u8, expiry_seconds: u64) !void {
        try self.context.ensureActive();
        var opened = try self.open(a, true);
        defer opened.deinit();
        const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
        const expires_ms = try std.math.mul(u64, expiry_seconds, std.time.ms_per_s);
        try opened.indexed.?.retireRetentionPin(namespace, owner, expires_ms, now);
    }
    pub const GcResult = struct { records_removed: usize = 0, floor: u64 = 0, complete: bool = false, collection: ?@import("wal/collector.zig").Collector.Result = null };
    /// Catalog/serving leases choose the safe logical cut. The shared collector
    /// subsequently reclaims pages under its persisted epoch/root-use contract.
    pub fn prune(self: Store, a: A, cut: u64, maximum: usize, dry_run: bool) !GcResult {
        if (maximum == 0 or maximum > 4096) return error.InvalidLakeMaintenanceLimits;
        var wal = try self.open(a, !dry_run);
        defer wal.deinit();
        const indexed = wal.indexed.?;
        const before = try indexed.captureRead(namespace);
        if (cut > before.snapshot.latest_lsn) return error.LakeWalCoverageGap;
        const floor = before.snapshot.first_lsn - 1;
        if (dry_run) {
            const now = @import("antfly_platform").time.realtimeNs() / std.time.ns_per_ms;
            const safe_cut = before.head.retentionCut(cut, now);
            return .{ .floor = floor, .records_removed = @intCast(@min(maximum, safe_cut -| floor)), .complete = safe_cut <= floor };
        }
        if (cut > floor) _ = try indexed.truncatePrefix(namespace, cut + 1);
        const more = try indexed.compactPrefixStepWithCancellation(namespace, @min(maximum, 256), catalog.types.contextCancellation(&self.context));
        const after = try indexed.captureRead(namespace);
        return .{ .floor = after.snapshot.first_lsn - 1, .records_removed = @intCast(after.head.physical_first_lsn - before.head.physical_first_lsn), .complete = !more };
    }
    /// A forward reader pins one authority and opens the WAL once. Consumers
    /// stop at their own group limits without materializing the pending suffix.
    pub const Reader = struct {
        wal: ObjectWal,
        cursor: IndexedWal.CapturedReader,
        position: u64,
        context: catalog.types.Context = .{},

        pub fn deinit(self: *Reader) void {
            self.cursor.deinit();
            self.wal.deinit();
        }
        pub fn next(self: *Reader, a: A) !?Record {
            return self.nextCaptured(a) catch |err| switch (err) {
                error.WalSnapshotExpired => error.LakeOverlayCoverageUnavailable,
                else => err,
            };
        }
        /// Keep expiry distinct from missing coverage and caller cancellation.
        /// A drain may yield already-owned rows, without renewing this root.
        pub fn nextCaptured(self: *Reader, a: A) !?Record {
            const row = (try self.cursor.next(a)) orelse return null;
            errdefer {
                a.free(row.payload);
                if (row.operation_id) |id| a.free(id);
            }
            const record = try adapt(row);
            if (record.lsn != self.position + 1) return error.LakeWalCoverageGap;
            self.position = record.lsn;
            return record;
        }
    };
    pub fn reader(self: *const Store, a: A, cut: u64) !Reader {
        return self.openReader(a, cut, null);
    }
    pub fn readerThrough(self: *const Store, a: A, cut: u64, through: u64) !Reader {
        return self.openReader(a, cut, through);
    }
    fn openReader(self: *const Store, a: A, cut: u64, through: ?u64) !Reader {
        var opened = try self.open(a, false);
        errdefer opened.deinit();
        const captured = try opened.indexed.?.captureRead(namespace);
        const snapshot = captured.snapshot;
        if (cut < snapshot.first_lsn - 1) return error.LakeOverlayCoverageUnavailable;
        const end = through orelse snapshot.latest_lsn;
        if (end < cut or end > snapshot.latest_lsn) return error.LakeWalCoverageGap;
        const cursor = try opened.indexed.?.capturedReader(a, namespace, captured, .{ .start_lsn = cut + 1, .end_lsn = end, .max_record_bytes = 32 * 1024 * 1024, .cancellation = catalog.types.contextCancellation(&self.context) });
        return .{ .wal = opened, .cursor = cursor, .position = cut, .context = self.context };
    }
    pub fn next(self: Store, a: A, cut: u64) !?Record {
        const head = try self.pin(a, cut) orelse return null;
        if (head.lsn == cut) return null;
        var wal = try self.open(a, false);
        defer wal.deinit();
        const rows = try wal.indexed.?.readCapturedRangeAlloc(a, namespace, head.captured, .{ .start_lsn = cut + 1, .end_lsn = cut + 1, .max_records = 1, .max_bytes = 32 * 1024 * 1024, .cancellation = catalog.types.contextCancellation(&self.context) });
        const records = try adaptRows(a, rows);
        defer a.free(records);
        return records[0];
    }
};

test "external lake segmented WAL replays committed history beyond admission backlog" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    const store: Store = .{ .client = memory.client(), .bucket = "archive", .prefix = "committed-replay" };
    // Catalog commit keeps pace with every append. The search publication is
    // older, which must not turn the catalog's admission window into a read cap.
    const count = max_pending + 8;
    for (0..count) |index| {
        const id = try std.fmt.allocPrint(a, "batch-{d}", .{index});
        try std.testing.expectEqual(index + 1, try store.append(a, id, "payload", index, index));
    }
    const range = try store.range(a, 0);
    try std.testing.expectEqual(@as(u64, count), range.lsn);
    try std.testing.expectEqual(@as(usize, count), range.records.len);
    for (range.records, 1..) |record, lsn| {
        try std.testing.expectEqual(lsn, record.lsn);
        try std.testing.expectEqualStrings("payload", record.payload);
    }
    var reader = try store.reader(a, 0);
    defer reader.deinit();
    for (1..count + 1) |lsn| {
        const record = (try reader.next(a)).?;
        try std.testing.expectEqual(lsn, record.lsn);
    }
    try std.testing.expect(try reader.next(a) == null);
}

test "external lake segmented WAL resolves lost tail response and fences concurrent admission" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var faults = objectstore.ScriptedFaultClient.init(alloc, memory.client());
    defer faults.deinit();
    var store: Store = .{ .client = faults.client(), .bucket = "archive", .prefix = "wal" };
    faults.put_filter = .{ .ptr = &faults, .matches = struct {
        fn call(_: *anyopaque, _: []const u8, key_name: []const u8, _: []const u8) bool {
            return std.mem.endsWith(u8, key_name, "/HEAD");
        }
    }.call };
    faults.next_put = .{ .commit_then_fail = error.ConnectionResetByPeer };
    try std.testing.expectEqual(@as(u64, 1), try store.append(a, "a", "one", 0, 0));
    try std.testing.expectEqual(@as(u64, 1), try store.append(a, "a", "one", 0, 0));
    try std.testing.expectError(error.WalIdempotencyConflict, store.append(a, "a", "changed", 1, 0));
    try std.testing.expectError(error.LakeCheckpointConflict, store.append(a, "b", "two", 0, 0));
    try std.testing.expectEqual(@as(u64, 2), try store.append(a, "b", "two", 1, 0));
    try std.testing.expectEqualStrings("one", (try store.next(a, 0)).?.payload);
    try std.testing.expectEqualStrings("two", (try store.next(a, 1)).?.payload);
    try std.testing.expect(try store.next(a, 2) == null);
    try std.testing.expectError(error.LakeWalCoverageGap, store.next(a, 3));
}

test "external lake segmented WAL bounds backlog retains old replay receipts and commits receipts atomically" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    var faults = objectstore.ScriptedFaultClient.init(alloc, memory.client());
    defer faults.deinit();
    const store: Store = .{ .client = faults.client(), .bucket = "archive", .prefix = "wal" };
    faults.put_filter = .{ .ptr = &faults, .matches = struct {
        fn call(_: *anyopaque, _: []const u8, key_name: []const u8, _: []const u8) bool {
            return std.mem.endsWith(u8, key_name, "/HEAD");
        }
    }.call };
    faults.next_put = .{ .commit_then_fail = error.ConnectionResetByPeer };
    try std.testing.expectEqual(@as(u64, 1), try store.append(a, "first", "one", 0, 0));
    try std.testing.expectEqual(@as(?u64, 1), try store.find(a, "first", "one"));
    for (1..max_pending) |index| {
        const id = try std.fmt.allocPrint(a, "batch-{d}", .{index});
        try std.testing.expectEqual(@as(u64, index + 1), try store.append(a, id, "data", index, 0));
    }
    try std.testing.expectError(error.LakeIngestionBackpressure, store.append(a, "full", "data", max_pending, 0));
    try std.testing.expectEqual(@as(u64, max_pending + 1), try store.append(a, "full", "data", max_pending, 1));
    try std.testing.expectEqual(@as(u64, 1), try store.append(a, "first", "one", 0, 0));
    try std.testing.expectEqual(@as(u64, 2), (try store.next(a, 1)).?.lsn);
    const canceled: std.atomic.Value(bool) = .init(true);
    var stopped = store;
    stopped.context.cancellation = objectstore.CancellationToken.fromAtomic(&canceled);
    try std.testing.expectError(error.Canceled, stopped.latest(a));
}

test "external lake WAL collection resumes bounded jobs and preserves old idempotency proofs" {
    const alloc = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var memory = objectstore.MemoryClient.init(alloc);
    defer memory.deinit();
    const store: Store = .{ .client = memory.client(), .bucket = "archive", .prefix = "wal" };
    for (0..6) |i| {
        const id = try std.fmt.allocPrint(a, "op-{d}", .{i});
        _ = try store.append(a, id, "same payload across different IDs", i, i);
    }
    const planned = try store.prune(a, 5, 1, true);
    try std.testing.expectEqual(@as(u64, 0), try store.gcFloor(a));
    try std.testing.expectEqual(@as(usize, 1), planned.records_removed);
    var result = try store.prune(a, 5, 1, false);
    try std.testing.expect(!result.complete);
    try std.testing.expectEqual(@as(u64, 5), result.floor);
    while (!result.complete) result = try store.prune(a, 5, 1, false);
    try std.testing.expectEqual(@as(u64, 1), (try store.find(a, "op-0", "same payload across different IDs")).?);
    try std.testing.expectError(error.WalIdempotencyConflict, store.find(a, "op-0", "different"));
    try std.testing.expectError(error.LakeOverlayCoverageUnavailable, store.range(a, 4));
    try std.testing.expectEqualStrings("same payload across different IDs", (try store.next(a, 5)).?.payload);
    const after = try store.prune(a, 6, 4096, false);
    try std.testing.expect(after.complete);
    try std.testing.expectEqual(@as(u64, 6), try store.gcFloor(a));
    try std.testing.expectEqual(@as(u64, 7), try store.append(a, "op-6", "new payload", 6, 6));
    const pending = try store.range(a, 6);
    try std.testing.expectEqual(@as(usize, 1), pending.records.len);
    try std.testing.expectEqualStrings("new payload", pending.records[0].payload);
}

test "external lake unified WAL shares indexed records and rejects an unmarked legacy prefix" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const ca = arena.allocator();
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    const store: Store = .{ .client = client, .bucket = "archive", .prefix = "new" };
    _ = try store.append(ca, "batch", "transaction body", 0, 0);
    var shared = try store.open(a, false);
    defer shared.deinit();
    const rows = try shared.indexed.?.readRangeAlloc(a, namespace, .{ .start_lsn = 1, .end_lsn = 1 });
    defer @import("wal/types.zig").freeRecords(a, rows);
    try std.testing.expectEqualStrings("transaction body", rows[0].payload);
    try std.testing.expectEqualStrings("batch", rows[0].operation_id.?);
    var old = try client.putObject("archive", "old/tail.json", "{\"lsn\":7}", .{});
    defer old.deinit(a);
    const legacy: Store = .{ .client = client, .bucket = "archive", .prefix = "old" };
    try std.testing.expectError(error.ManagedWalMigrationRequired, legacy.watermark(a));
    var listed = try client.listObjects("archive", .{ .prefix = "old/" });
    defer listed.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), listed.entries.len);
}

test "external lake unified WAL releases the opened store when the final checkpoint cancels" {
    const a = std.testing.allocator;
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var store: Store = .{ .client = memory.client(), .bucket = "archive", .prefix = "late-cancel" };
    var initial = try store.open(a, true);
    initial.deinit();
    const Probe = struct {
        calls: usize = 0,
        cancel_at: ?usize = null,
        fn check(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            if (self.cancel_at == self.calls) return error.Cancelled;
        }
    };
    var probe: Probe = .{};
    store.context.checkpoint = .{ .ptr = &probe, .check = Probe.check };
    var opened = try store.open(a, false);
    opened.deinit();
    try std.testing.expect(probe.calls >= 2);
    probe = .{ .cancel_at = probe.calls };
    try std.testing.expectError(error.Cancelled, store.open(a, false));
    store.context.checkpoint = null;
    var reopened = try store.open(a, false);
    reopened.deinit();
}

test "external lake unified WAL admission reuses format HEAD and receipt observation" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const Count = struct {
        var gets: usize = 0;
        var formats: usize = 0;
        var heads: usize = 0;
        fn get(raw: *anyopaque, alloc: A, bucket: []const u8, key: []const u8, opts: objectstore.GetOptions) !objectstore.GetResult {
            gets += 1;
            if (std.mem.endsWith(u8, key, "/WAL_FORMAT")) formats += 1;
            if (std.mem.endsWith(u8, key, "/HEAD")) heads += 1;
            const memory: *objectstore.MemoryClient = @ptrCast(@alignCast(raw));
            var inner = memory.client();
            inner.allocator = alloc;
            return inner.getObject(bucket, key, opts);
        }
    };
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    var vtable = client.vtable.*;
    vtable.get_object = Count.get;
    client.vtable = &vtable;
    const store: Store = .{ .client = client, .bucket = "archive", .prefix = "admission-reads" };
    _ = try store.append(scratch, "one", "payload one", 0, 0);
    Count.gets = 0;
    Count.formats = 0;
    Count.heads = 0;
    var admission = try store.beginAdmission(scratch, "two", "payload two");
    defer admission.deinit();
    try std.testing.expectEqual(@as(?u64, null), admission.observation.accepted);
    try std.testing.expectEqualStrings("payload one", (try admission.latest(scratch)).?.payload);
    try std.testing.expectEqual(@as(u64, 2), try admission.append(0));
    try std.testing.expectEqual(@as(usize, 1), Count.formats);
    try std.testing.expectEqual(@as(usize, 1), Count.heads);
    // One receipt seek plus the two updated tree paths, no repeated admission.
    try std.testing.expect(Count.gets <= 5);
}

test "external lake unified WAL admission fences stale validation and reconciles concurrent exact replay" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    var memory = objectstore.MemoryClient.init(a);
    defer memory.deinit();
    const store: Store = .{ .client = memory.client(), .bucket = "archive", .prefix = "admission-cas" };
    _ = try store.append(scratch, "one", "payload one", 0, 0);
    var stale = try store.beginAdmission(scratch, "stale", "payload stale");
    defer stale.deinit();
    var exact = try store.beginAdmission(scratch, "two", "payload two");
    defer exact.deinit();
    _ = try store.append(scratch, "two", "payload two", 1, 0);
    try std.testing.expectError(error.LakeCheckpointConflict, stale.append(0));
    try std.testing.expectEqual(@as(u64, 2), try exact.append(0));
    // Durable receipts survive payload retirement and still precede policy.
    _ = try store.prune(scratch, 2, 256, false);
    var replay = try store.beginAdmission(scratch, "two", "payload two");
    defer replay.deinit();
    try std.testing.expectEqual(@as(?u64, 2), replay.observation.accepted);
    try std.testing.expectEqual(@as(u64, 2), try replay.append(999));
    try std.testing.expectError(error.WalIdempotencyConflict, store.beginAdmission(scratch, "two", "changed"));
}
