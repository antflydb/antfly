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

//! Enrichment output counts by origin across a distributed table's ranges
//! (`POST /tables/{tableName}/enrichments/counts`, #1791). Each range owner
//! counts one bounded page of its own documents
//! (`DB.artifactOriginCountsRangeJson`, reached through the private
//! seed-plan lookup); ranges are visited in key order from `from` until
//! `limit` documents are counted, and `next` resumes the walk. Counts are
//! exact per page, not a snapshot across ranges.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const tables = @import("tables.zig");
const catalog = @import("table_catalog.zig");
const metadata_api = @import("../metadata/api.zig");
const operation = @import("antfly_local_sources").api_operation;
const metadata = @import("../metadata/table_manager.zig");

pub const Request = struct { from: []const u8 = "", limit: u32 = 1000 };

const Count = struct {
    name: []const u8,
    kind: []const u8,
    seeded: u64 = 0,
    generated: u64 = 0,
    external: u64 = 0,
    pending: u64 = 0,
};

const OwnerPage = struct {
    documents: u64,
    next: ?[]const u8 = null,
    enrichments: []const Count = &.{},
};

pub fn parseRequest(alloc: std.mem.Allocator, body: []const u8) !std.json.Parsed(Request) {
    const trimmed = std.mem.trim(u8, body, " \t\r\n");
    const parsed = record_reader.parseFromSlice(Request, alloc, if (trimmed.len == 0) "{}" else trimmed, .{}) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidArgument,
    };
    errdefer parsed.deinit();
    if (parsed.value.limit == 0 or parsed.value.limit > 100_000) return error.InvalidArgument;
    return parsed;
}

/// Walks the table's ranges in key order; `lookup.call(alloc, start_key,
/// plan)` returns one owner's JSON page. Returns the owned response body.
fn collectRanges(alloc: std.mem.Allocator, owners: []const *const metadata.RangeRecord, request: Request, lookup: anytype) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var totals = std.StringArrayHashMapUnmanaged(Count).empty;
    var documents: u64 = 0;
    var next: ?[]const u8 = null;
    var remaining: u64 = request.limit;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    for (owners, 0..) |owner, i| {
        const end = owner.end_key orelse "";
        // Ranges entirely before the cursor.
        if (owner.end_key != null and std.mem.order(u8, end, request.from) != .gt) continue;
        if (remaining == 0) {
            next = owner.start_key;
            break;
        }
        const start = if (std.mem.order(u8, request.from, owner.start_key) == .gt) request.from else owner.start_key;
        // A range reply can be large even when its document count is zero.
        // Only the aggregate keys, counters and resume key outlive this owner.
        _ = scratch.reset(.retain_capacity);
        const tmp = scratch.allocator();
        const plan = try std.json.Stringify.valueAlloc(tmp, .{ .origin_counts = .{ .from = start, .end = end, .limit = remaining } }, .{});
        const raw = try lookup.call(tmp, owner.start_key, plan);
        const page = record_reader.parseFromSliceLeaky(OwnerPage, tmp, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidResponse,
        };
        if (page.documents > remaining) return error.InvalidResponse;
        documents += page.documents;
        remaining -= page.documents;
        for (page.enrichments) |count| {
            if (@max(count.seeded, count.generated, count.external, count.pending) > page.documents) return error.InvalidResponse;
            const entry = try totals.getOrPut(a, count.name);
            if (!entry.found_existing) {
                const name = try a.dupe(u8, count.name);
                entry.key_ptr.* = name;
                entry.value_ptr.* = .{ .name = name, .kind = try a.dupe(u8, count.kind) };
            }
            entry.value_ptr.seeded += count.seeded;
            entry.value_ptr.generated += count.generated;
            entry.value_ptr.external += count.external;
            entry.value_ptr.pending += count.pending;
        }
        if (page.next) |resume_key| {
            next = try a.dupe(u8, resume_key);
            break;
        }
        if (remaining == 0 and i + 1 < owners.len) {
            next = owners[i + 1].start_key;
            break;
        }
    }
    return std.json.Stringify.valueAlloc(alloc, .{ .documents = documents, .next = next, .enrichments = totals.values() }, .{});
}

/// The handler entry: admin snapshot from `source`, owner lookups through
/// `reader` (a table read source).
pub fn collect(alloc: std.mem.Allocator, source: anytype, reader: anytype, name: []const u8, expected_table: ?u64, body: []const u8, request: operation.RequestContext) ![]u8 {
    const context = try request.platformDeadline();
    try context.ensureActive();
    var parsed = try parseRequest(alloc, body);
    defer parsed.deinit();
    var snapshot = (try source.adminSnapshot()) orelse return error.TopologyChanged;
    defer source.freeAdminSnapshot(&snapshot);
    const table = tables.findTableByName(&snapshot, name) orelse return error.TableNotFound;
    if (expected_table) |id| if (id != table.table_id) return error.TopologyChanged;
    if (table.sql_persistence != null) return error.RelationalTableUnsupported;
    const owners = try @import("../metadata/admin.zig").listTableRanges(alloc, &snapshot, table.table_id);
    defer alloc.free(owners);
    const epoch = catalog.sortedTransactionTopologyEpoch(table.*, owners);
    if (!catalog.rangesCoverKeyspace(owners)) return error.TopologyChanged;
    const Lookup = struct {
        reader: @TypeOf(reader),
        name: []const u8,
        context: operation.RequestContext,
        pub fn call(self: @This(), a: std.mem.Allocator, key: []const u8, plan: []const u8) ![]const u8 {
            try self.context.ensureActive();
            var response = (try self.reader.lookup(a, self.name, key, .{ .seed_plan_json = plan, .include_all_fields = false, .execution_deadline_ns = self.context.deadline_ns, .execution_io = self.context.deadline_io, .cancellation = self.context.cancellation }, .read_index)) orelse return error.TopologyChanged;
            defer response.deinit(a);
            return try a.dupe(u8, response.json);
        }
    };
    const page = try collectRanges(alloc, owners, parsed.value, Lookup{ .reader = reader, .name = name, .context = context });
    errdefer alloc.free(page);
    // Point reads route independently. A concurrent split can send the old
    // interval to only its first child. Confirm the table-specific cut before
    // returning a count or a cursor derived from those intervals.
    try context.ensureActive();
    const expected = catalog.transactionDecisionEpoch(&snapshot, epoch);
    if (source.routingSource()) |routing| {
        var current = try routing.linearizableSnapshot(context.deadline_ns);
        defer current.deinit();
        try confirmRouting(alloc, current.value, name, expected, context.deadline_ns);
    } else {
        var current = (try source.adminSnapshot()) orelse return error.TopologyChanged;
        defer source.freeAdminSnapshot(&current);
        try confirmRouting(alloc, .{ .metadata_group_id = current.status.metadata_group_id, .metadata_incarnation = current.status.metadata_incarnation, .tables = current.tables, .ranges = current.ranges }, name, expected, context.deadline_ns);
    }
    return page;
}

fn confirmRouting(alloc: std.mem.Allocator, current: metadata_api.CatalogRoutingSnapshot, name: []const u8, expected: u64, deadline: ?u64) !void {
    var plan = (try catalog.routePlanFromSnapshotUntil(alloc, current, name, .table, deadline)) orelse return error.TopologyChanged;
    defer plan.deinit(alloc);
    if (catalog.decisionEpochForAuthority(plan.metadata_group_id, plan.metadata_incarnation, plan.topology_epoch) != expected) return error.TopologyChanged;
}

test "enrichment counts page across ranges in key order and resume with next" {
    const alloc = std.testing.allocator;
    const ranges = [_]metadata.RangeRecord{
        .{ .table_id = 7, .group_id = 2, .start_key = "m", .end_key = null },
        .{ .table_id = 7, .group_id = 1, .start_key = "", .end_key = "m" },
        .{ .table_id = 9, .group_id = 3, .start_key = "", .end_key = null },
    };
    const Fake = struct {
        calls: *usize,
        pub fn call(self: @This(), a: std.mem.Allocator, key: []const u8, plan: []const u8) ![]const u8 {
            self.calls.* += 1;
            // The first range holds 3 documents, the second 5.
            if (key.len == 0) {
                try std.testing.expect(std.mem.indexOf(u8, plan, "\"end\":\"m\"") != null);
                return a.dupe(u8, "{\"documents\":3,\"next\":null,\"enrichments\":[{\"name\":\"s\",\"kind\":\"asset\",\"seeded\":2,\"generated\":1,\"external\":0,\"pending\":0}]}");
            }
            try std.testing.expect(std.mem.indexOf(u8, plan, "\"limit\":2") != null);
            return a.dupe(u8, "{\"documents\":2,\"next\":\"q\",\"enrichments\":[{\"name\":\"s\",\"kind\":\"asset\",\"seeded\":0,\"generated\":1,\"external\":0,\"pending\":1}]}");
        }
    };
    var calls: usize = 0;
    const body = try collectRanges(alloc, &.{ &ranges[1], &ranges[0] }, .{ .limit = 5 }, Fake{ .calls = &calls });
    defer alloc.free(body);
    try std.testing.expectEqual(@as(usize, 2), calls);
    try std.testing.expectEqualStrings("{\"documents\":5,\"next\":\"q\",\"enrichments\":[{\"name\":\"s\",\"kind\":\"asset\",\"seeded\":2,\"generated\":2,\"external\":0,\"pending\":1}]}", body);

    // A full page that ends on a range boundary resumes at the next range.
    calls = 0;
    const first = try collectRanges(alloc, &.{ &ranges[1], &ranges[0] }, .{ .limit = 3 }, Fake{ .calls = &calls });
    defer alloc.free(first);
    try std.testing.expect(std.mem.indexOf(u8, first, "\"next\":\"m\"") != null);
    try std.testing.expectEqual(@as(usize, 1), calls);
    try std.testing.expectError(error.InvalidArgument, parseRequest(alloc, "{\"limit\":0}"));
}

test "enrichment counts reuse scratch across empty range owners" {
    var key_bytes: [32][1]u8 = undefined;
    var ranges: [32]metadata.RangeRecord = undefined;
    for (&ranges, &key_bytes, 0..) |*range, *key, i| {
        key.* = .{@intCast(i + 1)};
        range.* = .{ .table_id = 7, .group_id = i + 1, .start_key = key, .end_key = if (i + 1 < ranges.len) &key_bytes[i + 1] else null };
    }
    const Fake = struct {
        pub fn call(_: @This(), a: std.mem.Allocator, _: []const u8, _: []const u8) ![]const u8 {
            _ = try a.alloc(u8, 8192);
            return "{\"documents\":0,\"enrichments\":[{\"name\":\"labels\",\"kind\":\"asset\"}]}";
        }
    };
    var owners: [ranges.len]*const metadata.RangeRecord = undefined;
    for (&owners, &ranges) |*owner, *range| owner.* = range;
    var bytes: [64 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&bytes);
    const body = try collectRanges(bounded.allocator(), &owners, .{}, Fake{});
    try std.testing.expect(std.mem.indexOf(u8, body, "\"name\":\"labels\"") != null);
}

test "enrichment counts discard a page if a range splits during its owner read" {
    const original = [_]metadata.RangeRecord{.{ .table_id = 7, .group_id = 1, .start_key = "" }};
    const split = [_]metadata.RangeRecord{
        .{ .table_id = 7, .group_id = 1, .start_key = "", .end_key = "m" },
        .{ .table_id = 7, .group_id = 2, .start_key = "m" },
    };
    const Fixture = struct {
        did_read: bool = false,
        split_on_read: bool,

        pub fn routingSource(_: *@This()) ?catalog.CatalogRoutingSource {
            return null;
        }

        pub fn adminSnapshot(self: *@This()) !?metadata_api.AdminSnapshot {
            return .{
                .status = .{ .metadata_group_id = 1, .metrics = .{} },
                .tables = @constCast(&[_]metadata.TableRecord{.{ .name = "docs", .table_id = 7 }}),
                .ranges = if (self.split_on_read and self.did_read) @constCast(&split) else @constCast(&original),
                .stores = &.{},
                .placement_intents = &.{},
                .split_transitions = &.{},
                .merge_transitions = &.{},
            };
        }

        pub fn freeAdminSnapshot(_: *@This(), _: *metadata_api.AdminSnapshot) void {}

        pub fn lookup(self: *@This(), a: std.mem.Allocator, _: []const u8, _: []const u8, _: anytype, _: anytype) !?@import("antfly_local_sources").api_table_read_source.LookupResponse {
            self.did_read = true;
            return .{ .version = 0, .json = try a.dupe(u8, "{\"documents\":1,\"enrichments\":[]}") };
        }
    };
    const alloc = std.testing.allocator;
    var fixture = Fixture{ .split_on_read = true };
    try std.testing.expectError(error.TopologyChanged, collect(alloc, &fixture, &fixture, "docs", 7, "{}", .{}));
    try std.testing.expect(fixture.did_read);
    fixture = .{ .split_on_read = false };
    const page = try collect(alloc, &fixture, &fixture, "docs", 7, "{}", .{});
    defer alloc.free(page);
    try std.testing.expect(std.mem.indexOf(u8, page, "\"documents\":1") != null);
}
