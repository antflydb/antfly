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

//! Apply the distributed-data campaign's public batches and topology
//! transitions to three independent projections of each replicated group.
//! The HTTP/LSM campaign additionally checks text indexing and process I/O.
const std = @import("std");
const vopr = @import("vopr");
const local = @import("antfly_local_sources");
const cluster = @import("replicated_cluster.zig");
const distributed = @import("distributed_data.zig");
const routing = @import("../api/table_catalog.zig");
const tables = @import("../metadata/table_manager.zig");
const Allocator = std.mem.Allocator;
const count = cluster.voters.len;
const left = 101;
const right = 102;
const table_id = 4553;
const pivot = "doc:m";

pub fn Scenario(comptime engine: cluster.Engine) type {
    return distributed.Scenario(struct {
        pub const name: []const u8 = "replicated-topology";
        pub const version: u32 = 3;
        pub const Context = u64;

        pub fn bind(ptr: ?*anyopaque) !Context {
            if (ptr != null) return error.ScenarioDoesNotAcceptContext;
            return 0;
        }

        pub fn bindSeed(seed: u64) Context {
            return seed;
        }

        pub fn run(a: Allocator, seed: Context, events: *vopr.event.Sink, schedule: distributed.Schedule) !void {
            try runHistory(a, engine, seed, schedule, events);
        }
    });
}

const Catalog = struct {
    group: *cluster.Group,
    views: [count]tables.TableManager,
    applied: [count]usize = @splat(0),

    const Operation = enum(u8) { create, split, finalize_split, merge, finalize_merge };

    fn init(a: Allocator, engine: cluster.Engine, seed: u64) !Catalog {
        return .{
            .group = try cluster.Group.init(a, engine, 1, seed),
            .views = @splat(tables.TableManager.init(a)),
        };
    }

    fn deinit(self: *Catalog) void {
        for (&self.views) |*view| view.deinit();
        self.group.deinit();
    }

    fn submit(self: *Catalog, op: Operation) !void {
        try self.group.append(@as(u128, @backingInt(op)) + 1, &.{@backingInt(op)});
        try self.refresh();
    }

    fn refresh(self: *Catalog) !void {
        for (&self.views, 0..) |*view, i| {
            const commands = self.group.history(i);
            for (commands[self.applied[i]..], self.applied[i] + 1..) |entry, index| {
                if (entry.first_index != index) continue;
                const op: Operation = @fromBackingInt(@intCast(entry.bytes[0]));
                try apply(view, op, self.group.allocator);
            }
            self.applied[i] = commands.len;
        }
    }

    fn apply(view: *tables.TableManager, op: Operation, a: Allocator) !void {
        switch (op) {
            .create => {
                try view.upsertTable(.{ .table_id = table_id, .name = "docs", .desired_replica_count = 3 });
                try view.upsertRange(.{ .group_id = left, .table_id = table_id, .start_key = "doc:a", .end_key = null });
            },
            .split => try view.requestSplit(.{
                .transition_id = table_id * 10_000 + 1,
                .table_id = table_id,
                .source_group_id = left,
                .destination_group_id = right,
                .split_key = pivot,
            }),
            .finalize_split => {
                const desired = try view.listDesiredSplitTransitions(a);
                defer view.freeSplitTransitions(a, desired);
                if (desired.len != 1) return error.MissingSplitIntent;
                desired[0].phase = .finalized;
                try view.applyFinalizedSplit(desired[0]);
            },
            .merge => try view.requestMerge(.{
                .transition_id = table_id * 10_000 + 2,
                .table_id = table_id,
                .donor_group_id = right,
                .receiver_group_id = left,
            }),
            .finalize_merge => {
                const desired = try view.listDesiredMergeTransitions(a);
                defer view.freeMergeTransitions(a, desired);
                if (desired.len != 1) return error.MissingMergeIntent;
                desired[0].phase = .finalized;
                try view.applyFinalizedMerge(desired[0]);
            },
        }
    }

    fn restart(self: *Catalog) !void {
        try self.group.coldRestart((self.group.contact + 1) % count);
        for (&self.views) |*view| {
            view.deinit();
            view.* = tables.TableManager.init(self.group.allocator);
        }
        self.applied = @splat(0);
        try self.refresh();
    }

    fn isolateContact(self: *Catalog) !void {
        const old = self.group.contact;
        var online: [count]bool = @splat(true);
        online[old] = false;
        try self.group.partition(online);
        try self.group.restart((old + 1) % count);
    }

    fn finish(self: *Catalog, op: Operation) !void {
        try self.submit(op);
        // A partitioned voter cannot have applied the cutover yet.
        for (self.group.online, 0..) |online, i| {
            if (!online and self.applied[i] >= self.applied[self.group.contact]) return error.PartitionBypassed;
        }
        try self.group.heal();
        try self.refresh();
    }

    fn route(self: *Catalog, key: []const u8) !u64 {
        var group: ?u64 = null;
        for (&self.views) |*view| {
            const first = view.ranges.getPtr(left) orelse return error.MissingReceiver;
            const second = view.ranges.getPtr(right);
            if (second) |other| {
                if (!std.mem.eql(u8, first.end_key orelse return error.OverlappingRanges, other.start_key) or
                    other.end_key != null or view.ranges.count() != 2) return error.InvalidSplitCoverage;
            } else if (first.end_key != null or view.ranges.count() != 1) return error.InvalidMergedCoverage;
            const ranges = [_]*const tables.RangeRecord{ first, second orelse first };
            const owner = routing.resolveGroupForKeyFromRanges(ranges[0..if (second == null) @as(usize, 1) else 2], key) orelse return error.RoutingGap;
            if (group != null and group.? != owner) return error.ReplicaRoutingDivergence;
            group = owner;
        }
        return group.?;
    }
};

const Projection = struct {
    backend: local.storage_mem_backend.Backend,
    store: local.storage_backend_erased.Store,

    fn init(a: Allocator) !*Projection {
        const self = try a.create(Projection);
        errdefer a.destroy(self);
        self.backend = .init(a, .{});
        errdefer self.backend.close();
        self.store = try self.backend.runtimeStore(a, .{ .name = "docs" });
        return self;
    }
    fn deinit(self: *Projection, a: Allocator) void {
        self.store.deinit();
        self.backend.close();
        a.destroy(self);
    }

    fn apply(self: *Projection, a: Allocator, body: []const u8) !void {
        var batch = try local.api_internal_batch.parseBatchRequest(a, body);
        defer batch.deinit(a);
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        var write = try self.store.beginWrite();
        errdefer write.abort();
        for (batch.writes) |item| try write.put(try local.storage_internal_keys.documentKeyAlloc(arena.allocator(), item.key), item.value);
        for (batch.deletes) |key| try write.delete(try local.storage_internal_keys.documentKeyAlloc(arena.allocator(), key));
        try write.commit();
    }

    fn read(self: *Projection, a: Allocator, key: []const u8) !?[]u8 {
        const physical = try local.storage_internal_keys.documentKeyAlloc(a, key);
        defer a.free(physical);
        var reader = try self.store.beginRead();
        defer reader.abort();
        const value = reader.get(physical) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        return try a.dupe(u8, value);
    }
};

const Shard = struct {
    group: *cluster.Group,
    views: [count]*Projection,

    fn init(a: Allocator, engine: cluster.Engine, id: u64, seed: u64) !Shard {
        const group = try cluster.Group.init(a, engine, id, seed);
        errdefer group.deinit();
        var views: [count]*Projection = undefined;
        var n: usize = 0;
        errdefer for (views[0..n]) |view| view.deinit(a);
        while (n < views.len) : (n += 1) views[n] = try Projection.init(a);
        return .{ .group = group, .views = views };
    }
    fn deinit(self: *Shard) void {
        for (self.views) |view| view.deinit(self.group.allocator);
        self.group.deinit();
    }
    fn restart(self: *Shard) !void {
        try self.group.coldRestart((self.group.contact + 1) % count);
        const a = self.group.allocator;
        for (&self.views, 0..) |*entry, i| {
            const view = try Projection.init(a);
            entry.*.deinit(a);
            entry.* = view;
            for (self.group.history(i), 1..) |command, index| {
                if (command.first_index == index) try view.apply(a, command.bytes);
            }
        }
    }
    fn append(self: *Shard, body: []const u8) !void {
        const index = self.group.history(self.group.contact).len;
        try self.group.append(index + 1, body);
        for (self.views, 0..) |view, i| {
            const entry = self.group.history(i)[index];
            if (entry.first_index != index + 1) return error.MissingBatch;
            try view.apply(self.group.allocator, entry.bytes);
        }
    }
    fn write(self: *Shard, catalog: *Catalog, body: []const u8) !void {
        const a = self.group.allocator;
        var batch = try local.api_internal_batch.parseBatchRequest(a, body);
        defer batch.deinit(a);
        for (batch.writes) |item| {
            if (try catalog.route(item.key) != self.group.id) return error.MisroutedWrite;
        }
        try self.append(body);
    }

    /// Copy the values actually committed on the source. Do not populate a
    /// successor from the seed bodies or the reference model's values.
    fn transfer(self: *Shard, dest: *Shard, keys: []const []const u8) !void {
        const a = self.group.allocator;
        var buf: std.Io.Writer.Allocating = .init(a);
        defer buf.deinit();
        try buf.writer.writeAll("{\"inserts\":{");
        for (keys, 0..) |key, i| {
            const value = try self.views[self.group.contact].read(a, key) orelse return error.TransferLostDocument;
            defer a.free(value);
            if (i != 0) try buf.writer.writeByte(',');
            try buf.writer.print("\"{s}\":{s}", .{ key, value });
        }
        try buf.writer.writeAll("},\"sync_level\":\"full_index\"}");
        try dest.append(buf.written());
    }
};

fn verify(catalog: *Catalog, source: *Shard, destination: *Shard, split: bool, post: bool) !void {
    const a = catalog.group.allocator;
    const keys = [_][]const u8{ "doc:a", "doc:m", "doc:z", "doc:b", "doc:y" };
    const titles = [_][]const u8{ "\"alpha\"", "\"mid\"", "\"zeta\"", "\"beta\"", "\"gamma\"" };
    for (keys, titles, 0..) |key, needle, index| {
        const expected = if (split and std.mem.order(u8, key, pivot) != .lt) destination else source;
        if (try catalog.route(key) != expected.group.id) return error.WrongShard;
        for (expected.views, 0..) |view, i| {
            const value = try view.read(a, key);
            defer if (value) |bytes| a.free(bytes);
            if (post or index < 3) {
                const bytes = value orelse return error.AcknowledgedWriteLost;
                if (std.mem.indexOf(u8, bytes, needle) == null) return error.WrongDocument;
            } else if (value != null) return error.UnacknowledgedWrite;
            if (split) {
                const other = if (expected == source) destination else source;
                if (try other.views[i].read(a, key)) |unexpected| {
                    defer a.free(unexpected);
                    return error.OverlappingShardData;
                }
            }
        }
    }
}

fn runHistory(a: Allocator, engine: cluster.Engine, seed: u64, schedule: distributed.Schedule, events: *vopr.event.Sink) !void {
    const evidence = try cluster.ProtocolEvidence.begin(a, events);
    var catalog = try Catalog.init(a, engine, seed);
    defer catalog.deinit();
    defer evidence.finish(&.{catalog.group});
    var source = try Shard.init(a, engine, left, seed);
    defer source.deinit();
    defer evidence.finish(&.{source.group});
    var destination = try Shard.init(a, engine, right, seed);
    defer destination.deinit();
    defer evidence.finish(&.{destination.group});

    try catalog.submit(.create);
    source.group.delay_next = schedule.delayed_transport;
    try source.write(&catalog, distributed.split_seed_batch_body);
    if (schedule.delayed_transport != (source.group.delayed_count != 0)) return error.TransportScheduleNotApplied;
    try catalog.submit(.split);
    switch (schedule.split_failure) {
        .restart_metadata_leader => try catalog.restart(),
        .restart_source_group_leader => try source.restart(),
        .partition_metadata_leader => try catalog.isolateContact(),
        else => return error.InvalidDistributedDataSplitFaultChoice,
    }
    try source.transfer(&destination, &.{ "doc:m", "doc:z" });
    try catalog.finish(.finalize_split);
    try source.append(distributed.split_left_cutover_body);

    // The fault schedule requires storage loss after split. Rebuild both
    // application projections without using any previous projection bytes.
    try source.restart();
    try destination.restart();
    try catalog.restart();
    try verify(&catalog, &source, &destination, true, false);
    try source.write(&catalog, distributed.split_left_post_batch_body);
    try destination.write(&catalog, distributed.split_right_post_batch_body);
    try verify(&catalog, &source, &destination, true, true);

    try catalog.submit(.merge);
    switch (schedule.merge_failure) {
        .none => {},
        .restart_metadata_leader => try catalog.restart(),
        .restart_donor_group_leader => try destination.restart(),
        .partition_metadata_leader => try catalog.isolateContact(),
    }
    try destination.transfer(&source, &.{ "doc:m", "doc:y", "doc:z" });
    try catalog.finish(.finalize_merge);
    try verify(&catalog, &source, &destination, false, true);
    try catalog.restart();
    try source.restart();
    try verify(&catalog, &source, &destination, false, true);
}
