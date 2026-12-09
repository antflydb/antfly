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

//! Compare full and paged catalog publication while an independent client
//! compiles and executes SELECT 1 against the embedded SQL runtime.
const std = @import("std");
const local = @import("antfly_local_sources");
const catalog = local.sql_catalog;
const clock = @import("antfly_platform").time;
const GroupIndex = @import("data/runtime_status_group_index.zig");
const status = local.api_runtime_status;
const a = std.heap.smp_allocator;
const Quota = @import("antfly_platform").allocator.reclamation.Quota;
const Mode = enum { scan, indexed, paged };
const SQL = struct {
    fn resolve(_: *anyopaque, _: std.mem.Allocator, _: local.sql_ast.Name, _: catalog.Action) !catalog.Table {
        return error.UnexpectedTable;
    }
    fn scan(_: *anyopaque, _: std.mem.Allocator, _: catalog.Table, _: catalog.Scan) !catalog.Page {
        return error.UnexpectedTable;
    }
    fn mutate(_: *anyopaque, _: std.mem.Allocator, _: std.mem.Allocator, _: catalog.Table, _: []const catalog.Mutation) !catalog.MutationOutcome {
        return error.UnexpectedTable;
    }
    fn checkpoint(_: *anyopaque) !void {}
    fn query() !void {
        var ctx: u8 = 0;
        const backend: catalog.Backend = .{ .ptr = &ctx, .vtable = &.{ .resolve = resolve, .scan = scan, .mutate = mutate, .checkpoint = checkpoint } };
        var plan = try local.sql_compiler.compile(a, "SELECT 1", .{});
        defer plan.deinit();
        var result = try local.sql_runtime.execute(a, backend, &plan, &.{}, .{});
        defer result.deinit();
        try std.testing.expectEqual(@as(usize, 1), result.output.rows.len);
    }
};
const Foreground = struct {
    stop: std.atomic.Value(bool) = .init(false),
    started: std.Io.Event = .unset,
    samples: []u64,
    queries: usize = 0,

    fn run(self: *@This()) !void {
        // Wake the controller on startup failure so it can join this worker.
        errdefer self.started.set(std.testing.io);
        var prng = std.Random.DefaultPrng.init(0);
        while (!self.stop.load(.acquire)) {
            const ns = clock.monotonicNs();
            try SQL.query();
            const elapsed = clock.monotonicNs() - ns;
            self.queries += 1;
            // Reservoir sampling bounds instrumentation memory on slow sweeps.
            const slot = if (self.queries <= self.samples.len) self.queries - 1 else prng.random().uintLessThan(usize, self.queries);
            if (slot < self.samples.len) self.samples[slot] = elapsed;
            if (self.queries == 1) self.started.set(std.testing.io);
        }
    }
};

const Cache = status.TableRuntimeSnapshotCache;

fn pageToken(catalog_read: *Cache.CatalogToken, names: []const []const u8) !Cache.CatalogToken {
    // Move each observed epoch once. The final full token then authorizes
    // removal only for unseen names captured before this sweep.
    var page: Cache.CatalogToken = .{
        .alloc = catalog_read.alloc,
        .topology_revision = catalog_read.topology_revision,
        .invalidation_epoch = catalog_read.invalidation_epoch,
        .observation_generation = catalog_read.observation_generation,
        .target_observation_revision = catalog_read.target_observation_revision,
        .complete_catalog = false,
    };
    try page.table_epochs.ensureTotalCapacity(page.alloc, @intCast(names.len));
    for (names) |name| {
        const observation = catalog_read.table_epochs.fetchRemove(name) orelse continue;
        page.table_epochs.putAssumeCapacityNoClobber(observation.key, observation.value);
    }
    return page;
}

fn groupForTable(table: usize, ids: []const u64, ranges: []const GroupIndex.Group, index: ?GroupIndex) !u64 {
    if (index) |groups| {
        const matches = groups.forTable(table);
        try std.testing.expectEqual(@as(usize, 1), matches.len);
        return matches[0].group_id;
    }
    var found: ?u64 = null;
    for (ids) |id| {
        const range = for (ranges) |range| {
            if (range.group_id == id) break range;
        } else continue;
        if (range.table_id == table) found = id;
    }
    return found orelse error.MissingLocalGroup;
}

fn publish(cache: *Cache, token: *Cache.CatalogToken, names: []const []const u8, table_offset: usize, ids: []const u64, ranges: []const GroupIndex.Group, index: ?GroupIndex) !usize {
    const memory = cache.alloc;
    const rows = try memory.alloc(status.TableRuntimeSnapshot, names.len);
    defer memory.free(rows);
    var built: usize = 0;
    errdefer for (rows[0..built]) |*row| row.deinit(memory);
    for (names, rows, table_offset..) |name, *row, table| {
        const group = try groupForTable(table, ids, ranges, index);
        const owned_name = try memory.dupe(u8, name);
        errdefer memory.free(owned_name);
        const statuses = try memory.alloc(status.LocalTableRuntimeStatus, 1);
        statuses[0] = .{ .group_id = group, .stats = .{} };
        row.* = .{ .table_name = owned_name, .statuses = .{ .items = statuses } };
        built += 1;
    }
    built = 0; // publishRefresh consumes every row, including on error.
    var result = try cache.publishRefresh(token, rows);
    defer result.deinit();
    try std.testing.expectEqual(rows.len, result.published_tables);
    return result.removed_tables;
}

fn measure(table_count: usize, mode: Mode) !void {
    const measured_sweeps = 20;
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const fixture = scratch.allocator();
    const names = try fixture.alloc([]const u8, table_count);
    const ids = try fixture.alloc(u64, table_count);
    const Intent = struct { record: struct { local_node_id: u64, group_id: u64 } };
    const intents = try fixture.alloc(Intent, table_count);
    const ranges = try fixture.alloc(GroupIndex.Group, table_count);
    const last_publication = try fixture.alloc(u64, table_count);
    @memset(last_publication, clock.monotonicNs());
    for (names, ids, 0..) |*name, *id, i| {
        name.* = try std.fmt.allocPrint(fixture, "table-{}", .{i});
        id.* = i;
        intents[i] = .{ .record = .{ .local_node_id = 1, .group_id = i } };
    }

    var quota = Quota.init(a, std.math.maxInt(usize));
    defer quota.deinit();
    const memory = quota.allocator();
    var cache = Cache.init(memory);
    defer cache.deinit();
    var foreground: Foreground = .{ .samples = try a.alloc(u64, 16 * 1024) };
    defer a.free(foreground.samples);
    var worker = try std.testing.io.concurrent(Foreground.run, .{&foreground});
    defer {
        foreground.stop.store(true, .release);
        worker.await(std.testing.io) catch {};
    }
    try foreground.started.wait(std.testing.io);
    var cpu_ns: u64 = 0;
    var max_age_ns: u64 = 0;
    var max_sweep_ns: u64 = 0;
    var peak_temporary_bytes: usize = 0;
    for (0..measured_sweeps + 1) |sweep| {
        // Move the groups and replace a table on every pass. Every variant
        // must remove exactly the old name and publish all current groups.
        names[table_count - 1] = if (sweep % 2 == 0) "changing-a" else "changing-b";
        for (ranges, 0..) |*range, i| range.* = .{ .group_id = i, .table_id = (i + sweep) % table_count };
        const started = clock.monotonicNs();
        const cost = clock.threadCpuNs() orelse return error.SkipZigTest;
        const retained = quota.live_bytes;
        quota.peak_bytes = retained;
        var observed = try cache.beginCatalogRead(memory, null);
        defer observed.deinit();
        for (names) |name| try cache.observeCatalogTable(&observed, name);
        var index = if (mode == .scan) null else try GroupIndex.init(memory, intents, 1, false, ranges);
        defer if (index) |*groups| groups.deinit(memory);
        const width = if (mode == .paged) 16 else table_count;
        var removed: usize = 0;
        var start: usize = 0;
        while (start < table_count) : (start += width) {
            const end = @min(table_count, start + width);
            var page = if (mode == .paged) try pageToken(&observed, names[start..end]) else null;
            defer if (page) |*token| token.deinit();
            removed += try publish(&cache, if (page) |*token| token else &observed, names[start..end], start, ids, ranges, index);
            const now = clock.monotonicNs();
            for (last_publication[start..end]) |*stamp| {
                if (sweep > 0) max_age_ns = @max(max_age_ns, now - stamp.*);
                stamp.* = now;
            }
            if (mode == .paged) std.Thread.yield() catch {};
        }
        if (mode == .paged) removed += try publish(&cache, &observed, &.{}, 0, ids, ranges, index);
        try std.testing.expectEqual(@as(usize, @intFromBool(sweep != 0)), removed);
        if (sweep > 0) {
            peak_temporary_bytes = @max(peak_temporary_bytes, quota.peak_bytes - retained);
            cpu_ns += clock.threadCpuNs().? - cost;
            max_sweep_ns = @max(max_sweep_ns, clock.monotonicNs() - started);
        }
    }
    foreground.stop.store(true, .release);
    try worker.await(std.testing.io);
    const samples = foreground.samples[0..@min(foreground.queries, foreground.samples.len)];
    try std.testing.expect(samples.len != 0);
    std.mem.sort(u64, samples, {}, std.sort.asc(u64));
    std.debug.print("status mode={s} tables={} cpu_us={} max_age_us={} max_sweep_us={} peak_temporary_bytes={} sql_n={} sql_sample_n={} sql_p99_us={}\n", .{
        @tagName(mode),                         table_count,          cpu_ns / (measured_sweeps * 1000), max_age_ns / 1000,
        max_sweep_ns / 1000,                    peak_temporary_bytes, foreground.queries,                samples.len,
        samples[samples.len * 99 / 100] / 1000,
    });
}

test "storage contention benchmark runtime status publication" {
    for ([_]usize{ 64, 256 }) |tables| {
        for ([_]Mode{ .scan, .indexed, .paged }) |mode| try measure(tables, mode);
    }
}
