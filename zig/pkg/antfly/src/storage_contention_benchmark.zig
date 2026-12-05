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

//! Run with zig build storage-contention-benchmark -Doptimize=ReleaseFast.
const std = @import("std");
const src = @import("antfly_local_sources");

test "storage contention benchmark artifact readers" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/bench.aflite", .{tmp.sub_path});
    defer a.free(path);
    var store = try src.storage_lite_docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = io });
    defer store.close();
    store.maintenance_start_suppressed = true;
    var indexes = src.storage_lite_index_storage.Store.init(a, &store);
    var payload: [8192]u8 = undefined;
    var keys: [64][9]u8 = undefined;
    for (&keys, 0..) |*key, i| {
        _ = try std.fmt.bufPrint(key, "/key-{d:0>4}", .{i});
        @memset(&payload, @intCast(i));
        try indexes.storage().writeFileAbsolute(key, &payload);
    }
    for ([_]bool{ false, true }) |distinct| {
        var sources: [64]src.segment_source.Source = undefined;
        var opened: usize = 0;
        defer for (sources[0..opened]) |*source| source.close();
        const start = std.Io.Clock.awake.now(io);
        for (&sources, 0..) |*source, i| {
            source.* = try store.openArtifactSource(&keys[if (distinct) i else 0]);
            opened += 1;
        }
        const elapsed = start.durationTo(std.Io.Clock.awake.now(io));
        var handles: std.AutoHashMapUnmanaged(std.Io.File.Handle, void) = .empty;
        defer handles.deinit(a);
        var independently_locked: usize = 0;
        var state = store.artifact_registry.?.first;
        while (state) |current| : (state = current.next) {
            try handles.put(a, current.reader.file.handle, {});
            if (current.marker) |marker| {
                try handles.put(a, marker.handle, {});
                independently_locked += 1;
                const witness = try std.Io.Dir.cwd().openFile(io, current.marker_path, .{ .mode = .read_write });
                defer witness.close(io);
                try std.testing.expect(!try witness.tryLock(io, .exclusive));
            }
        }
        try std.testing.expectEqual(1 + independently_locked, handles.count());
        std.debug.print("artifact distinct={} sources={d} physical_reader_and_marker_fds={d} open_us={d}\n", .{ distinct, opened, handles.count(), @divTrunc(elapsed.nanoseconds, 1000) });
        while (opened > 0) {
            opened -= 1;
            defer sources[opened].close();
            var first: [1]u8 = undefined;
            try sources[opened].readInto(0, &first);
            try std.testing.expectEqual(@as(u8, if (distinct) @intCast(opened) else 0), first[0]);
        }
    }
}

test "storage contention benchmark retains independent readers through generation replacement" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/generations.aflite", .{tmp.sub_path});
    defer a.free(path);
    var store = try src.storage_lite_docstore.Store.createWithOptions(a, path, .{ .no_sync = true, .io = io, .reclamation = .{ .enabled = false } });
    var owner_open = true;
    defer if (owner_open) store.close();
    store.maintenance_start_suppressed = true;
    var index = src.storage_lite_index_storage.Store.init(a, &store);
    const first: [64 * 1024]u8 = @splat(42);
    const second: [64 * 1024]u8 = @splat(93);
    try index.storage().writeFileAbsolute("/artifact", &first);
    var old = try store.openArtifactSource("/artifact");
    defer old.close();
    try index.storage().writeFileAbsolute("/artifact", &second);
    _ = try store.vacuum();
    var fresh = try store.openArtifactSource("/artifact");
    defer fresh.close();
    store.close();
    owner_open = false;
    var result: [128]u8 = undefined;
    try old.readInto(3000, &result);
    try std.testing.expectEqualSlices(u8, first[3000..][0..result.len], &result);
    try fresh.readInto(3000, &result);
    try std.testing.expectEqualSlices(u8, second[3000..][0..result.len], &result);
}

test "storage contention benchmark keyed outbox recovery capture" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    for ([_]usize{ 128, 1024 * 1024 }) |size| {
        var backend = src.storage_mem_backend.Backend.init(a, .{});
        defer backend.close();
        var store = try src.storage_docstore.DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        const payload = try a.alloc(u8, size);
        defer a.free(payload);
        @memset(payload, 17);
        for (0..16) |i| {
            const key = try src.storage_db_durable_outbox.durableReplicationOutboxKeyAlloc(a, .batch, i + 1, 1, payload);
            defer a.free(key);
            try store.putBatch(&.{.{ .key = key, .value = payload }}, &.{});
        }
        var max_owned: usize = 0;
        var capture_ns: i96 = 0;
        var max_capture_ns: i96 = 0;
        var pages: usize = 0;
        var records: usize = 0;
        while (records < 16) {
            var meter = std.testing.FailingAllocator.init(a, .{});
            const start = std.Io.Clock.awake.now(io);
            var page = try src.storage_db_durable_outbox_store.readPending(meter.allocator(), &store);
            defer page.deinit(meter.allocator());
            const elapsed = start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
            capture_ns += elapsed;
            max_capture_ns = @max(max_capture_ns, elapsed);
            max_owned = @max(max_owned, meter.allocated_bytes - meter.freed_bytes);
            try std.testing.expect(page.entries.len > 0);
            pages += 1;
            for (page.entries) |entry| {
                try std.testing.expectEqualSlices(u8, payload, entry.value);
                try src.storage_db_durable_outbox_store.clearPublished(&store, entry.key);
                records += 1;
            }
        }
        std.debug.print("outbox payload_bytes={d} records={d} pages={d} max_owned_bytes={d} max_capture_us={d} total_capture_us={d}\n", .{ size, records, pages, max_owned, @divTrunc(max_capture_ns, 1000), @divTrunc(capture_ns, 1000) });
    }
}

test "storage contention benchmark one HA flush keeps its record quota across byte-limited pages" {
    const a = std.testing.allocator;
    const outbox = src.storage_db_durable_outbox;
    const contract = src.storage_db_replication_contract;
    const namespace = src.storage_db_doc_identity_namespace.Namespace;
    const Sink = struct {
        completed: std.StaticBitSet(18) = .empty,
        fn next(_: *anyopaque) u64 {
            return 1;
        }
        fn identity(_: *anyopaque) contract.Publisher.Identity {
            return .{ .table_id = 0, .shard_id = 0, .timeline_id = 1, .epoch = 1 };
        }
        fn publish(_: contract.AsyncEffectMirror, _: outbox.Kind, _: []const u8, _: namespace) !u64 {
            return error.UnexpectedPublish;
        }
        fn recover(_: contract.AsyncEffectMirror, _: outbox.Kind, intent: outbox.DurableReplicationOutbox, _: namespace) !u64 {
            try std.testing.expectEqual(@as(usize, 1024 * 1024), intent.payload.len);
            return intent.from_lsn;
        }
        fn preflight(_: contract.AsyncEffectMirror, _: bool) !void {}
        fn complete(mirror: contract.AsyncEffectMirror, lsn: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(mirror.publisher.ptr));
            try std.testing.expect(lsn >= 1 and lsn <= 17 and !self.completed.isSet(@intCast(lsn)));
            self.completed.set(@intCast(lsn));
        }
    };
    var directory = try src.common_test_directory.TestDirectory.init("outbox-flush-bytes");
    defer directory.cleanup();
    var sink: Sink = .{};
    var db = try src.storage_db_selected_root.db.DB.open(a, directory.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    db.local_execution.replication_async_effect_mirror = .{ .publisher = .{ .ptr = &sink, .vtable = &.{ .next_lsn = Sink.next, .identity = Sink.identity, .publish = Sink.publish, .recover = Sink.recover, .preflight = Sink.preflight, .complete = Sink.complete } } };
    const payload = try a.alloc(u8, 1024 * 1024);
    defer a.free(payload);
    @memset(payload, 79);
    for (1..18) |lsn| {
        const key = try outbox.durableReplicationOutboxKeyAlloc(a, .primary_effect, lsn, 1, payload);
        defer a.free(key);
        const encoded = try outbox.encodeDurableReplicationOutboxAlloc(a, lsn, payload);
        defer a.free(encoded);
        try db.core.store.putBatch(&.{.{ .key = key, .value = encoded }}, &.{});
    }
    db.local_execution.durable_replication_outbox_maybe.store(true, .release);
    try db.flushDurableReplicationOutboxes();
    try std.testing.expectEqual(@as(usize, 16), sink.completed.count());
    try db.flushDurableReplicationOutboxes();
    try std.testing.expectEqual(@as(usize, 17), sink.completed.count());
    var pending = try src.storage_db_durable_outbox_store.readPending(a, db.core.store);
    defer pending.deinit(a);
    try std.testing.expect(pending.isEmpty());
}
