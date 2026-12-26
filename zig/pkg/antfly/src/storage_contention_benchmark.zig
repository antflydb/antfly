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
        const expected_leases: usize = if (distinct) sources.len else 1;
        try std.testing.expectEqual(expected_leases, independently_locked);
        try std.testing.expectEqual(1 + expected_leases, handles.count());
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

test "storage contention benchmark retained numeric widening" {
    const Counter = struct {
        fn check(raw: *anyopaque) !void {
            const checks: *usize = @ptrCast(@alignCast(raw));
            checks.* += 1;
        }
    };
    var timings: [2][12]i96 = undefined;
    var peaks: [2]usize = undefined;
    for (0..12) |trial| for (0..2) |order| {
        const controlled = (trial + order) % 2 == 1;
        var budget: src.sql_memory_budget = .{ .backing = std.heap.smp_allocator, .limit = 128 << 20 };
        var store = src.sql_typed_store.Store.init(budget.allocator());
        defer store.deinit();
        var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
        defer arena.deinit();
        var work: src.sql_array_value.Budget = .{};
        const narrow = try src.sql_scalar.numericTextLeaky(arena.allocator(), "1.2300", &work);
        const wide = try src.sql_scalar.numericTextLeaky(arena.allocator(), "1e100", &work);
        for (0..32_768) |i| _ = try store.append(&.{if (i % 16 == 0) .{} else narrow});
        var checks: usize = 0;
        if (controlled) store.widen_control = .{ .ptr = &checks, .check = Counter.check };
        const start = std.Io.Clock.awake.now(std.testing.io);
        _ = try store.append(&.{wide});
        const elapsed = start.durationTo(std.Io.Clock.awake.now(std.testing.io)).nanoseconds;
        try std.testing.expect((try store.cell(arena.allocator(), 0, 0)).sql_null);
        var context: src.sql_numeric_value.Context = .{ .alloc = arena.allocator() };
        try std.testing.expectEqualStrings("1.2300", try src.sql_numeric_value.format(&context, (try store.cell(arena.allocator(), 32_767, 0)).numeric.?.*));
        timings[@intFromBool(controlled)][trial] = elapsed;
        if (controlled) try std.testing.expect(checks >= 128) else try std.testing.expectEqual(@as(usize, 0), checks);
        peaks[@intFromBool(controlled)] = budget.peak;
    };
    for (&timings, peaks, 0..) |*samples, peak, idx| {
        std.mem.sort(i96, samples, {}, std.sort.asc(i96));
        std.debug.print("numeric_widen controlled={} rows=32768 peak_bytes={} median_us={}\n", .{ idx == 1, peak, @divTrunc(samples[5] + samples[6], 2000) });
    }
}

test "storage contention benchmark streaming SSTable finish" {
    const table = src.storage_lsm_table_file;
    const count = 131_072;
    for ([_]usize{ count, count * 8 }) |expected_entries| {
        var budget: src.sql_memory_budget = .{ .backing = std.heap.smp_allocator, .limit = 128 << 20 };
        // Measure encoder heap independently of where the caller writes the table.
        var memory = table.MemoryTableSink.init(std.heap.smp_allocator);
        defer memory.deinit();
        var sink = memory.sink();
        var encoder = try table.StreamingEncoder.init(budget.allocator(), &sink, expected_entries, .{ .block_compression = .none });
        defer encoder.deinit();
        try appendBenchmarkEntries(&encoder, count);
        const append_peak = budget.peak;
        const before_finish = budget.live;
        budget.peak = before_finish;
        const start = std.Io.Clock.awake.now(std.testing.io);
        var result = try encoder.finish();
        const elapsed = start.durationTo(std.Io.Clock.awake.now(std.testing.io)).nanoseconds;
        defer result.filter.deinit(budget.allocator());
        try std.testing.expectEqual(@as(usize, count), result.entry_count);
        std.debug.print("sstable_finish entries={d} expected={d} peak_bytes={d} finish_extra_bytes={d} elapsed_us={d} table_hash={x}\n", .{ count, expected_entries, @max(append_peak, budget.peak), budget.peak - before_finish, @divTrunc(elapsed, 1000), std.hash.Wyhash.hash(0, memory.out.items) });
    }
}

fn appendBenchmarkEntries(writer: anytype, count: usize) !void {
    for (0..count) |i| {
        var buf: [24]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "{d:0>8}:doc", .{i});
        try writer.appendEntry(.{ .namespace_name = "docs", .key = key, .value = "x" });
    }
}

test "storage contention benchmark streaming SSTable finish on disk" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(std.testing.io, ".", a);
    defer a.free(root);
    var native = try src.storage_lsm_backend_storage_io.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const count = 131_072;
    for ([_]usize{ count, count * 8 }, 1..) |expected_entries, run_id| {
        var writer: src.storage_lsm_backend_repository.StreamingRunFileWriter = undefined;
        try writer.initInPlace(native.storage(), std.heap.smp_allocator, root, run_id, expected_entries, 64 << 20, .{}, .none, .first_separator, null, .normal);
        defer writer.deinit();
        try appendBenchmarkEntries(&writer, count);
        const start = std.Io.Clock.awake.now(std.testing.io);
        var result = try writer.finish();
        const elapsed = start.durationTo(std.Io.Clock.awake.now(std.testing.io)).nanoseconds;
        defer std.heap.smp_allocator.free(result.path);
        defer result.filter.deinit(std.heap.smp_allocator);
        try std.testing.expectEqual(@as(usize, count), result.entry_count);
        try std.testing.expectEqual(result.size_bytes, try native.storage().fileSize(result.path));
        std.debug.print("sstable_disk entries={d} expected={d} elapsed_us={d} file_bytes={d}\n", .{ count, expected_entries, @divTrunc(elapsed, 1000), result.size_bytes });
    }
}

test "storage contention benchmark protected sorted runs" {
    const a = std.heap.smp_allocator;
    const io = std.testing.io;
    const repository = src.storage_lsm_backend_repository;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try src.storage_lsm_backend_storage_io.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    try repository.ensureOpenDirsWithStorage(storage, root);
    var scope = repository.RunProtection.initForStore(io, &@splat(13), @splat(21));
    defer scope.deinit();
    const count = 8192;
    var value: [2048]u8 = @splat(42);
    var baseline_size: usize = 0;
    var baseline_hash: ?u64 = null;
    for (0..6) |trial| for (0..2) |order| {
        const protected = (trial + order) % 2 == 1;
        const id = 1 + trial * 2 + order;
        const start = std.Io.Clock.awake.now(io);
        var writer: repository.StreamingRunFileWriter = undefined;
        try writer.initWithProtection(storage, a, root, id, count, 64 << 20, .{}, .none, .none, null, .cold_sequential, if (protected) &scope else null);
        defer writer.deinit();
        for (0..count) |i| {
            var key: [16]u8 = undefined;
            const name = try std.fmt.bufPrint(&key, "row-{d:0>6}", .{i});
            std.mem.writeInt(u64, value[0..8], i, .little);
            try writer.appendEntry(.{ .namespace_name = "data", .key = name, .value = &value });
        }
        var result = try writer.finish();
        const write_ns = start.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
        defer a.free(result.path);
        defer result.filter.deinit(a);
        var encrypted = if (protected) try repository.ProtectedRunFile.open(storage, a, root, id, &scope) else null;
        defer if (encrypted) |*file| file.deinit();
        var plain = if (!protected) try storage.mapDirectImmutableArtifact(a, result.path) else null;
        defer if (plain) |*file| file.deinit();
        const logical: usize = @intCast(if (encrypted) |*file| file.reader.length else plain.?.bytes.len);
        if (baseline_size == 0) baseline_size = logical;
        try std.testing.expectEqual(baseline_size, logical);
        var read_ns: i96 = 0;
        for (0..2) |_| {
            var hash = std.hash.Wyhash.init(0);
            var out: [4096]u8 = undefined;
            const reading = std.Io.Clock.awake.now(io);
            for (0..512) |page| {
                const offset = (104729 * page) % (logical - out.len);
                if (encrypted) |*file| {
                    try file.readInto(offset, &out);
                } else {
                    @memcpy(&out, plain.?.bytes[offset..][0..out.len]);
                }
                hash.update(&out);
            }
            read_ns = reading.durationTo(std.Io.Clock.awake.now(io)).nanoseconds;
            const digest = hash.final();
            if (baseline_hash) |expected| try std.testing.expectEqual(expected, digest) else baseline_hash = digest;
        }
        std.debug.print("sorted_run trial={d} protected={} rows={d} logical={d} physical={d} write_us={d} warm_512x4k_us={d} writer_suite={s}\n", .{
            trial, protected, count, logical, result.size_bytes, @divTrunc(write_ns, 1000), @divTrunc(read_ns, 1000), if (protected) @tagName(scope.write_suite) else "none",
        });
    };
}
