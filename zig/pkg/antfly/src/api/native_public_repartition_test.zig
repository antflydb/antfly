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
const local = @import("antfly_local_sources");
const Cover = @import("../storage/native_retained_cover.zig").Owner;
test "native public retained cover merges old ranges once on a new owner" {
    const a = std.testing.allocator;
    var repository_directory = try local.common_test_directory.TestDirectory.init("public-retained-repository");
    defer repository_directory.cleanup();
    var repository = try @import("native_query_repository.zig").Repository.init(a, null, null, .standalone, repository_directory.path());
    defer repository.deinit();
    const DB = local.storage_db_db.DB;
    const cut_mod = local.storage_db_native_query_cut;
    const Cut = @typeInfo(@FieldType(local.storage_db_types.SearchRequest, "native_query_cut")).optional.child;
    const Range = @typeInfo(@FieldType(Cut, "cover")).pointer.child;
    const id: [64]u8 = @splat('e');
    const expiry = cut_mod.nowMs() + 300_000;
    const origins: [2]Range = .{
        .{ .group_id = 10, .namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 }, .start_key = "", .end_key = "m" },
        .{ .group_id = 20, .namespace = .{ .table_id = 7, .shard_id = 20, .range_id = 21 }, .start_key = "m" },
    };
    for (origins, 0..) |origin, index| {
        var donor_directory = try local.common_test_directory.TestDirectory.init("public-retained-donor");
        defer donor_directory.cleanup();
        var donor = try DB.open(a, donor_directory.path(), .{ .identity_namespace = origin.namespace });
        defer donor.close();
        donor.backend_runtime.query_cut_repository = repository.capability();
        try donor.addIndex(.{ .name = "body_text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
        try donor.batch(.{ .writes = &.{.{ .key = if (index == 0) "a" else "z", .value = "{\"body\":\"original\",\"amount\":5}" }}, .sync_level = .full_index });
        try donor.captureQueryCut(.{ .id = &id, .table_id = 7, .expires_ms = expiry, .create = true, .cover = &origins, .recipe = .{ .schema_json = "", .read_schema_json = "", .indexes_json = "{\"body_text\":{\"name\":\"body_text\",\"type\":\"full_text\",\"field\":\"body\"}}" } }, .none);
    }
    var carrier_directory = try local.common_test_directory.TestDirectory.init("public-retained-carrier");
    defer carrier_directory.cleanup();
    var carrier = try DB.open(a, carrier_directory.path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = 30, .range_id = 31 } });
    defer carrier.close();
    carrier.backend_runtime.query_cut_repository = repository.capability();
    try carrier.batch(.{ .writes = &.{.{ .key = "new", .value = "{}" }}, .sync_level = .full_index });
    const cut: Cut = .{ .id = &id, .table_id = 7, .expires_ms = expiry, .cover = &origins, .recipe = .{ .schema_json = "", .read_schema_json = "", .indexes_json = "{\"body_text\":{\"name\":\"body_text\",\"type\":\"full_text\",\"field\":\"body\"}}" } };
    var owner = try Cover.init(a, &carrier, "docs", cut, .none);
    defer owner.deinit();
    const original_ranges = owner.source().resident_db.?;
    try std.testing.expectError(error.CatalogGenerationChanged, original_ranges.leaseGroup(a, "docs", 30, 0, .{}));
    try std.testing.expectError(error.CatalogGenerationChanged, original_ranges.leaseGroup(a, "other", 10, 0, .{}));
    var owned = try local.api_query.parseQueryRequest(a, null, "docs", "{\"indexes\":[\"body_text\"],\"full_text_search\":{\"match\":\"original\",\"field\":\"body\"},\"limit\":1,\"order_by\":[{\"field\":\"_id\"}]}");
    defer owned.deinit(a);
    owned.req.remote_snapshot = try a.dupe(u8, "native2:test");
    var response = try owner.execute(a, owned.req);
    defer response.deinit(a);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, response.json, .{});
    defer parsed.deinit();
    const first = parsed.value.object.get("responses").?.array.items[0];
    const hits = first.object.get("hits").?.object.get("hits").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), hits.len);
    try std.testing.expectEqualStrings("a", hits[0].object.get("_id").?.string);
    try std.testing.expectEqualStrings("native2:test", first.object.get("remote_snapshot").?.string);
    const sort = try std.json.Stringify.valueAlloc(a, hits[0].object.get("_sort").?, .{});
    defer a.free(sort);
    const next_json = try std.fmt.allocPrint(a, "{{\"indexes\":[\"body_text\"],\"full_text_search\":{{\"match\":\"original\",\"field\":\"body\"}},\"limit\":1,\"order_by\":[{{\"field\":\"_id\"}}],\"search_after\":{s}}}", .{sort});
    defer a.free(next_json);
    var next = try local.api_query.parseQueryRequest(a, null, "docs", next_json);
    defer next.deinit(a);
    // Explicit replay must gather term statistics over both original
    // ranges even after the outer owner has consumed the public token.
    next.req.remote_snapshot = try a.dupe(u8, "native2:test");
    next.req.read_mode = .snapshot;
    next.req.profile = true;
    var second_response = try owner.execute(a, next.req);
    defer second_response.deinit(a);
    var second = try std.json.parseFromSlice(std.json.Value, a, second_response.json, .{});
    defer second.deinit();
    const second_page = second.value.object.get("responses").?.array.items[0];
    try std.testing.expectEqualStrings("native2:test", second_page.object.get("remote_snapshot").?.string);
    const second_hits = second_page.object.get("hits").?.object.get("hits").?.array.items;
    try std.testing.expectEqual(@as(usize, 1), second_hits.len);
    try std.testing.expectEqualStrings("z", second_hits[0].object.get("_id").?.string);

    // The direct provider routes the whole prior cover to group 30.
    // Only the original generations contain the second page.
    const reads = @import("table_reads.zig");
    const Carrier = struct {
        fn lease(ptr: *anyopaque, _: std.mem.Allocator, _: []const u8, group: u64, _: u64, _: reads.ResidentDbSource.LeaseOptions) !?reads.ResidentDbLease {
            if (group != 30) return error.CatalogGenerationChanged;
            return .{ .ptr = ptr, .db = @ptrCast(@alignCast(ptr)), .release_fn = release };
        }
        fn release(_: *anyopaque, _: std.mem.Allocator) void {}
    };
    var route = cut;
    route.cover = &.{.{ .group_id = 30, .namespace = carrier.core.identity_namespace, .start_key = "" }};
    var current = try Cover.init(a, &carrier, "docs", route, .none);
    defer current.deinit();
    var direct = current.source();
    direct.retained_cover = false;
    direct.resident_db = .{ .ptr = &carrier, .lease_group = Carrier.lease };
    var replay = next.req;
    replay.native_query_cut = cut;
    replay.include_all_fields = false;
    replay.include_stored = false;
    replay.relation_aggregations_json =
        \\{"page":{"from":"$query_results","aggregation":{"type":"sum","field":"amount"}}}
    ;
    var direct_page = (try direct.source().query(a, "docs", replay, .stale)) orelse return error.TableNotFound;
    defer direct_page.deinit(a);
    var decoded = try std.json.parseFromSlice(std.json.Value, a, direct_page.json, .{});
    defer decoded.deinit();
    const original = decoded.value.object.get("responses").?.array.items[0];
    try std.testing.expectEqualStrings("native2:test", original.object.get("remote_snapshot").?.string);
    const rows = original.object.get("hits").?.object.get("hits").?.array.items;
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expectEqualStrings("z", rows[0].object.get("_id").?.string);
    if (rows[0].object.get("_source")) |source| try std.testing.expect(source == .null or source.object.count() == 0);
    const page = original.object.get("aggregations").?.object.get("page").?.object.get("value").?;
    try std.testing.expectEqual(@as(f64, 5), try std.json.parseFromValueLeaky(f64, a, page, .{}));
}
