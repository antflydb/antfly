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

pub const std = @import("std");
const stable_sort = @import("../common/stable_sort.zig");

pub const topology_records = @import("../common/topology_records.zig");
pub const TableRecord = topology_records.TableRecord;

// TableDefinition is the preferred product/control-plane name. TableRecord
// remains as the current storage/runtime name during the migration.
pub fn sortKeyspaceRanges(comptime Range: type, ranges: []Range) void {
    stable_sort.sort(Range, ranges, {}, struct {
        pub fn lessThan(_: void, lhs: Range, rhs: Range) bool {
            return std.mem.order(u8, lhs.start_key, rhs.start_key) == .lt;
        }
    }.lessThan);
}

/// Validate a sorted, gap-free, non-overlapping partition of the complete
/// byte-string keyspace. The empty start and open final end are routing
/// sentinels, not optional decoration: omitting either would publish a table
/// for which some document keys have no owner.
pub fn validateCompleteKeyspaceRanges(ranges: anytype) !void {
    if (ranges.len == 0 or ranges[0].start_key.len != 0 or
        ranges[ranges.len - 1].end_key != null)
        return error.InvalidRangeTopology;

    for (ranges, 0..) |range, index| {
        if (range.end_key) |end_key| {
            if (end_key.len == 0 or std.mem.order(u8, range.start_key, end_key) != .lt)
                return error.InvalidRangeTopology;
        } else if (index != ranges.len - 1) {
            return error.InvalidRangeTopology;
        }
        if (index > 0) {
            const previous_end = ranges[index - 1].end_key orelse
                return error.InvalidRangeTopology;
            if (!std.mem.eql(u8, previous_end, range.start_key))
                return error.InvalidRangeTopology;
        }
    }
}

/// Read-only copies preserve the already materialized query catalog.
pub fn cloneTable(alloc: std.mem.Allocator, record: TableRecord) !TableRecord {
    return cloneTableMode(alloc, record, false);
}

/// Canonicalize derived state only when publishing an authoritative definition.
/// Callers may have changed indexes_json while retaining an older projection.
pub fn cloneTableForPublication(alloc: std.mem.Allocator, record: TableRecord) !TableRecord {
    return cloneTableMode(alloc, record, true);
}

fn cloneTableMode(alloc: std.mem.Allocator, record: TableRecord, publication: bool) !TableRecord {
    const sql_native_indexes_json = try alloc.dupe(u8, record.sql_native_indexes_json);
    errdefer alloc.free(sql_native_indexes_json);
    const full_text_read_index = if (record.full_text_read_index) |name| try alloc.dupe(u8, name) else null;
    errdefer if (full_text_read_index) |name| alloc.free(name);
    const lake_index_catalog_json = try alloc.dupe(u8, record.lake_index_catalog_json);
    errdefer alloc.free(lake_index_catalog_json);
    const relational_retirement_json = try alloc.dupe(u8, record.relational_retirement_json);
    errdefer alloc.free(relational_retirement_json);
    var storage_migration = record.storage_migration;
    if (storage_migration) |*migration| migration.request.job_id = try alloc.dupe(u8, migration.request.job_id);
    errdefer if (storage_migration) |migration| alloc.free(migration.request.job_id);
    const name = try alloc.dupe(u8, record.name);
    errdefer alloc.free(name);
    const description = try alloc.dupe(u8, record.description);
    errdefer alloc.free(description);
    const schema_json = try alloc.dupe(u8, record.schema_json);
    errdefer alloc.free(schema_json);
    const read_schema_json = try alloc.dupe(u8, record.read_schema_json);
    errdefer alloc.free(read_schema_json);
    const indexes_json = try alloc.dupe(u8, record.indexes_json);
    errdefer alloc.free(indexes_json);
    const query_indexes_json = if (publication)
        (try @import("../api/index_aliases.zig").queryProjectionIfNeeded(alloc, record.indexes_json)) orelse try alloc.dupe(u8, "")
    else
        try alloc.dupe(u8, record.query_indexes_json);
    errdefer alloc.free(query_indexes_json);
    const replication_sources_json = try alloc.dupe(u8, record.replication_sources_json);
    errdefer alloc.free(replication_sources_json);
    const placement_role = try alloc.dupe(u8, record.placement_role);
    errdefer alloc.free(placement_role);
    const restore_backup_id = try alloc.dupe(u8, record.restore_backup_id);
    errdefer alloc.free(restore_backup_id);
    const restore_location = try alloc.dupe(u8, record.restore_location);
    errdefer alloc.free(restore_location);
    return .{
        .sql_persistence = record.sql_persistence,
        .sql_materialized_view_id = record.sql_materialized_view_id,
        .sql_native_indexes_json = sql_native_indexes_json,
        .schema_reader_requirements = record.schema_reader_requirements,
        .full_text_read_index = full_text_read_index,
        .requires_statement_timeline = record.requires_statement_timeline,
        .statement_timeline = record.statement_timeline,
        .storage = record.storage,
        .routing_storage_binding = record.routing_storage_binding,
        .routing_has_dag = record.routing_has_dag,
        .object_storage_generation = record.object_storage_generation,
        .object_storage_identity = record.object_storage_identity,
        .lake_index_catalog_json = lake_index_catalog_json,
        .relational_retirement_json = relational_retirement_json,
        .storage_migration = storage_migration,
        .table_id = record.table_id,
        .name = name,
        .description = description,
        .schema_json = schema_json,
        .read_schema_json = read_schema_json,
        .indexes_json = indexes_json,
        .query_indexes_json = query_indexes_json,
        .replication_sources_json = replication_sources_json,
        .placement_role = placement_role,
        .restore_backup_id = restore_backup_id,
        .restore_location = restore_location,
        .desired_replica_count = record.desired_replica_count,
        .min_ranges = record.min_ranges,
    };
}

pub fn freeTable(alloc: std.mem.Allocator, record: TableRecord) void {
    @import("record_memory.zig").freeTable(alloc, record);
}

test "index alias read clones copy the materialized projection without parsing receipt history" {
    const a = std.testing.allocator;
    // A read copy must be independent of parsing the authoritative catalog.
    // Publication, unlike copying, still rejects invalid input.
    const record: TableRecord = .{ .table_id = 7, .name = "docs", .indexes_json = "{invalid _index_aliases", .query_indexes_json = "{\"a\":{\"type\":\"full_text\"},\"_index_aliases\":{\"live\":{\"index\":\"a\"}}}" };
    const copy = try cloneTable(a, record);
    defer freeTable(a, copy);
    try std.testing.expectEqualStrings(record.query_indexes_json, copy.query_indexes_json);
    try std.testing.expect(copy.query_indexes_json.ptr != record.query_indexes_json.ptr);
    try std.testing.expectError(error.SyntaxError, cloneTableForPublication(a, record));
}

test "index alias publication replaces stale projections and removes retired controls" {
    const a = std.testing.allocator;
    var before: TableRecord = .{ .table_id = 7, .name = "docs", .indexes_json = "{\"a\":{\"type\":\"full_text\"},\"b\":{\"type\":\"full_text\"},\"_index_aliases\":{\"live\":{\"index\":\"b\",\"readiness\":{\"complete\":true}}},\"_index_alias_receipts\":{}}", .query_indexes_json = "stale" };
    const Check = struct {
        fn publish(allocator: std.mem.Allocator, record: TableRecord) !void {
            const owned = try cloneTableForPublication(allocator, record);
            defer freeTable(allocator, owned);
            try std.testing.expect(owned.query_indexes_json.len != 0);
            try std.testing.expect(!std.mem.eql(u8, record.query_indexes_json, owned.query_indexes_json));
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.publish, .{before});
    const published = try cloneTableForPublication(a, before);
    defer freeTable(a, published);
    try std.testing.expect(std.mem.indexOf(u8, published.query_indexes_json, "readiness") == null);
    try std.testing.expect(std.mem.indexOf(u8, published.query_indexes_json, "_index_alias_receipts") == null);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, published.query_indexes_json, .{});
    defer parsed.deinit();
    try std.testing.expectEqualStrings("b", try @import("../api/index_aliases.zig").resolve(parsed.value, "live"));
    before.indexes_json = "{}";
    before.query_indexes_json = published.query_indexes_json;
    const removed = try cloneTableForPublication(a, before);
    defer freeTable(a, removed);
    try std.testing.expectEqualStrings("", removed.query_indexes_json);
}
