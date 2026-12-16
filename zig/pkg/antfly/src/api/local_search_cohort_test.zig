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
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
const query_api = @import("antfly_local_sources").api_query;
const sc = @import("search_cohort.zig");
const Group = @import("local_search_cohort.zig").Group(db_mod.DB, db_mod.types.SearchRequest);

pub fn rankedAggregation() !void {
    const alloc = std.testing.allocator;
    var left_path = try TestDirectory.init("ranked-cohort-left");
    defer left_path.cleanup();
    var right_path = try TestDirectory.init("ranked-cohort-right");
    defer right_path.cleanup();
    var left = try db_mod.DB.open(alloc, left_path.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer left.close();
    var right = try db_mod.DB.open(alloc, right_path.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer right.close();
    for ([_]*db_mod.DB{ &left, &right }) |db| {
        try db.setSchemaJson(alloc,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
    }
    // Identical terms on shards with different document frequencies have
    // different shard-local BM25 scores, but the same global score.
    try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"archive\",\"n\":2}" }}, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{
        .{ .key = "x", .value = "{\"body\":\"archive\",\"n\":3}" },
        .{ .key = "y", .value = "{\"body\":\"other\",\"n\":90}" },
        .{ .key = "z", .value = "{\"body\":\"other\",\"n\":91}" },
    }, .sync_level = .full_index });

    // This raises only the right-hand sequence. Local sequence numbers
    // are incomparable, even for an instantaneously captured statement.
    try right.batch(.{ .writes = &.{.{ .key = "w", .value = "{\"body\":\"other\",\"n\":92}" }}, .sync_level = .full_index });
    const shard: db_mod.types.SearchRequest = .{
        .index_name = "text",
        .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
        .include_all_fields = true,
        .include_stored = true,
        .limit = 100,
        .aggregations_json = "",
    };
    const ids = [_]u64{ 21, 34 };
    var first: Group = .{ .db = &left, .request = &shard, .group_id = ids[0], .table_id = 7, .topology_epoch = 5 };
    var second: Group = .{ .db = &right, .request = &shard, .group_id = ids[1], .table_id = 7, .topology_epoch = 5 };
    var ranked = try sc.acquireRouted(db_mod.DB.RankedStatement, alloc, &.{ first.participant(), second.participant() }, &ids, .{
        .table_id = 7,
        .topology_epoch = 5,
    });
    defer ranked.deinit();
    try std.testing.expect(first.held == null and second.held == null);

    // Both writes and replay finish before statistics, scoring, hydration
    // or aggregation. Only the two old rows are valid for this statement.
    try left.batch(.{ .deletes = &.{"a"}, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive archive\",\"n\":80}" }}, .sync_level = .full_index });
    var req = shard;
    req.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    var meta: query_api.QueryResponseMeta = .{};
    defer meta.deinit(alloc);
    var result = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &meta);
    defer result.deinit();
    try std.testing.expectEqual(2, meta.shard_reads.len);
    try std.testing.expectEqual(@as(u64, 1), meta.shard_reads[0].read_revision);
    try std.testing.expectEqual(@as(u64, 2), meta.shard_reads[1].read_revision);
    try std.testing.expectEqual(ids[0], meta.shard_reads[0].group_id);
    try std.testing.expectEqual(ids[1], meta.shard_reads[1].group_id);
    try std.testing.expectEqual(@as(?u64, null), result.read_revision);
    try std.testing.expectEqual(2, result.total_hits);
    try std.testing.expectEqual(2, result.hits.len);
    const a = result.hits[0];
    const b = result.hits[1];
    try std.testing.expect(!std.mem.eql(u8, a.id, b.id));
    for (result.hits) |hit| {
        try std.testing.expect(std.mem.eql(u8, hit.id, "a") or std.mem.eql(u8, hit.id, "x"));
        try std.testing.expect(hit.score != null and hit.score.? > 0);
    }
    try std.testing.expectApproxEqAbs(a.score.?, b.score.?, 0.00001);
    var page_meta: query_api.QueryResponseMeta = .{};
    defer page_meta.deinit(alloc);
    req.offset = 1;
    req.limit = 1;
    var page = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &page_meta);
    defer page.deinit();
    try std.testing.expectEqual(1, page.hits.len);
    try std.testing.expectEqualStrings(b.id, page.hits[0].id);
    try std.testing.expectEqual(1, page_meta.aggregation_results.len);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, page_meta.aggregation_results[0].value_json.?));
    try std.testing.expectEqual(1, meta.aggregation_results.len);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, meta.aggregation_results[0].value_json.?));
}
