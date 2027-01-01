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

//! Real primary/replay/graph owners, not a graph-only snapshot simulation.
const std = @import("std");
const db_mod = @import("db.zig");
const types = @import("types.zig");
const directory_mod = @import("../../common/test_directory.zig");

fn seed(database: *db_mod.DB, phase: []const u8, target: []const u8, sync: types.SyncLevel) !void {
    const a = std.testing.allocator;
    const root = try std.fmt.allocPrint(a, "{{\"phase\":\"{s}\",\"_edges\":{{\"g\":{{\"cites\":[{{\"target\":\"{s}\",\"weight\":2.5}}]}}}}}}", .{ phase, target });
    defer a.free(root);
    const value = try std.fmt.allocPrint(a, "{{\"phase\":\"{s}\"}}", .{phase});
    defer a.free(value);
    try database.batch(.{ .writes = &.{
        .{ .key = "root", .value = root },
        .{ .key = "old", .value = value },
        .{ .key = "new", .value = value },
    }, .sync_level = sync });
}

fn capture(database: *db_mod.DB, names: []const []const u8) !db_mod.DB.RelationalStatementSnapshot {
    var fence = (try database.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
    defer fence.release();
    return database.captureRelationalStatementSnapshotWithIndexes(.{ .graphs = names });
}

test "retained graph statement cut binds protected membership to graph aliases and the live grant" {
    const dependencies = @import("enrichment/context_dependency_store.zig");
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-membership-grants");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{
        .identity_namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 3 },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer database.close();
    try database.addIndex(.{ .name = "g", .kind = .graph, .coverage_generation = 42, .config_json = "{}" });
    try database.addIndex(.{ .name = "text", .kind = .full_text, .coverage_generation = 43, .config_json = "{}" });
    try seed(&database, "topaz", "old", .full_index);

    const prefix = try dependencies.publicationAudiencePrefixAlloc(a, "brief");
    defer a.free(prefix);
    const source = try std.mem.concat(a, u8, &.{ prefix, "t:1" });
    defer a.free(source);
    try database.core.store.put(source, "");
    const request: types.SearchRequest = .{
        .return_mode = .parent,
        .filter_query_json = "{\"match_none\":{}}",
        .authorization_filter_query_json = "{\"doc_id\":[\"root\",\"old\"]}",
        .recorded_context_audience = .{ .artifacts = &.{"brief"}, .allowed_source_ids = &.{"t:1"} },
        .index_alias_fences = &.{.{ .name = "g", .incarnation = 42 }},
        .limit = 10,
    };
    var statement = blk: {
        var fence = (try database.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
        defer fence.release();
        var invalid = request;
        invalid.index_alias_fences = &.{.{ .name = "g", .incarnation = 41 }};
        try std.testing.expectError(error.CatalogGenerationChanged, database.captureRankedStatementAtFence(a, invalid, &fence));
        invalid.index_alias_fences = &.{ .{ .name = "g", .incarnation = 42 }, .{ .name = "text", .incarnation = 43 } };
        try std.testing.expectError(error.UnsupportedQueryRequest, database.captureRankedStatementAtFence(a, invalid, &fence));
        invalid = request;
        invalid.recorded_context_audience.?.allowed_source_ids = &.{};
        try std.testing.expectError(error.Forbidden, database.captureRankedStatementAtFence(a, invalid, &fence));
        break :blk try database.captureRankedStatementAtFence(a, request, &fence);
    };
    defer statement.deinit();
    var anchors = request;
    anchors.order_by = &.{.{ .field = "_id" }};
    anchors.filter_query_json = "";
    anchors.authorization_filter_query_json = "";
    anchors.include_stored = false;
    anchors.include_all_fields = false;
    var match = blk: {
        var fence = (try database.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
        defer fence.release();
        break :blk try database.captureRankedStatementAtFence(a, anchors, &fence);
    };
    defer match.deinit();
    try match.validateDelivery(a);
    var empty = anchors;
    empty.order_by = &.{};
    empty.filter_doc_ids_positive = true;
    var stamp = blk: {
        var fence = (try database.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
        defer fence.release();
        break :blk try database.captureRankedStatementAtFence(a, empty, &fence);
    };
    defer stamp.deinit();
    {
        var page = try stamp.searchShard(a, &.{});
        defer page.result.deinit();
        try std.testing.expect(page.result.identity_read_generation != null);
        try std.testing.expectEqual(0, page.result.total_hits);
        try std.testing.expectEqual(0, page.result.hits.len);
        try stamp.validateDelivery(a);
    }
    // A plain text seed and its subsequent graph lookups must keep both
    // incarnations. A lone text fence cannot stand in for a graph.
    var ranked = empty;
    ranked.filter_doc_ids_positive = false;
    ranked.index_alias_fences = &.{ .{ .name = "text", .incarnation = 43 }, .{ .name = "g", .incarnation = 42 } };
    ranked.index_name = "text";
    ranked.return_mode = .member;
    // All three documents match "topaz". Only the graph root can be
    // exposed as a scored seed under this row grant.
    ranked.authorization_filter_query_json = "{\"doc_id\":[\"root\"]}";
    ranked.full_text = .{ .match = .{ .field = "phase", .text = "topaz" } };
    var seed_page = blk: {
        var fence = (try database.tryRankedStatementReadFence()) orelse return error.TestUnexpectedResult;
        defer fence.release();
        var partial = ranked;
        partial.index_alias_fences = ranked.index_alias_fences[0..1];
        try std.testing.expectError(error.UnsupportedQueryRequest, database.captureRankedStatementAtFence(a, partial, &fence));
        partial.index_alias_fences = ranked.index_alias_fences[1..];
        try std.testing.expectError(error.UnsupportedQueryRequest, database.captureRankedStatementAtFence(a, partial, &fence));
        break :blk try database.captureRankedStatementAtFence(a, ranked, &fence);
    };
    defer seed_page.deinit();
    {
        try std.testing.expectError(error.RetainedReadSequenceMismatch, seed_page.searchShard(a, &.{&.{}}));
        // An empty rewrite still has to bind the original row grant.
        try seed_page.bindScope(.{});
        var page = try seed_page.searchShard(a, &.{&.{}});
        defer page.result.deinit();
        try std.testing.expectEqual(1, page.result.hits.len);
        try std.testing.expectEqualStrings("root", page.result.hits[0].id);
        try seed_page.validateDelivery(a);
    }
    var selected = empty;
    selected.filter_doc_ids = &.{"old"};
    selected.index_alias_fences = ranked.index_alias_fences;
    var lookup = blk: {
        var fence = (try database.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
        defer fence.release();
        var partial = selected;
        partial.index_alias_fences = selected.index_alias_fences[0..1];
        try std.testing.expectError(error.UnsupportedQueryRequest, database.captureRankedStatementAtFence(a, partial, &fence));
        break :blk try database.captureRankedStatementAtFence(a, selected, &fence);
    };
    defer lookup.deinit();
    {
        var page = try lookup.searchShard(a, &.{});
        defer page.result.deinit();
        try std.testing.expectEqual(1, page.result.hits.len);
        try std.testing.expectEqualStrings("old", page.result.hits[0].id);
        try lookup.validateDelivery(a);
    }
    const visible = try statement.authorizeGraphKeys(a, &.{ "root", "old", "new" });
    defer a.free(visible);
    try std.testing.expectEqualSlices(bool, &.{ true, true, false }, visible);
    var resolved = request;
    resolved.filter_query_json = "{\"doc_id\":[\"old\"]}";
    resolved.recorded_context_audience = null; // A rewrite cannot replace the owner's authority.
    try statement.bindScope(resolved);
    try statement.validateDelivery(a);
    const added_source = try std.mem.concat(a, u8, &.{ prefix, "t:2" });
    defer a.free(added_source);
    try database.core.store.put(added_source, "");
    try std.testing.expectError(error.Forbidden, statement.validateDelivery(a));
    try std.testing.expectError(error.Forbidden, match.validateDelivery(a));
    try std.testing.expectError(error.Forbidden, stamp.validateDelivery(a));
    try std.testing.expectError(error.Forbidden, seed_page.validateDelivery(a));
    try std.testing.expectError(error.Forbidden, lookup.validateDelivery(a));
}

test "retained graph statement cut preserves primary row and graph generation across mutation and index drop" {
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-statement-cut");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer database.close();
    try database.setSchemaJson(a,
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"phase":{"type":"keyword"}},"additionalProperties":true}}}}
    );
    try database.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
    try database.addIndex(.{ .name = "unselected", .kind = .graph, .config_json = "{}" });
    try database.batch(.{ .activate_range_tracking = true });
    try seed(&database, "before", "old", .full_index);
    var pinned = try capture(&database, &.{"g"});
    defer pinned.deinit();
    try std.testing.expectEqual(@as(usize, 1), pinned.graphs.len);
    try seed(&database, "after", "new", .full_index);
    try std.testing.expect(try database.deleteIndex("g"));
    var graph = try database.relationalGraphSnapshotPage(&pinned, a, .{ .index = "g", .key = "root", .edge_types = &.{"cites"} });
    defer graph.deinit(a);
    try graph.proof.validate();
    try std.testing.expect(pinned.read_at_ns != 0);
    try std.testing.expectEqual(pinned.read_at_ns, graph.proof.ttl_read_at_ns);
    try std.testing.expectEqual(@as(usize, 1), graph.page.edges.len);
    try std.testing.expectEqualStrings("old", graph.page.edges[0].target);
    try std.testing.expectEqual(@as(f64, 2.5), graph.page.edges[0].weight);
    try std.testing.expectError(error.SqlStatementSnapshotRequired, database.relationalGraphSnapshotPage(&pinned, a, .{ .index = "unselected", .key = "root" }));
    const rows = try database.openDocumentReadSessionAtSnapshot(a, "", "", .{ .include_range_proofs = true, .relational_query = .{ .fields = &.{"phase"} } }, &pinned);
    defer rows.deinit();
    var row_count: usize = 0;
    while (true) {
        var page = try rows.next(a, 2);
        defer page.deinit();
        for (page.rows) |row| {
            try std.testing.expectEqualStrings("before", row.value.object.get("phase").?.string);
            row_count += 1;
        }
        if (page.after == null) break;
    }
    try std.testing.expectEqual(@as(usize, 3), row_count);
}

test "retained graph statement cut expands a physical frontier on an activated owner" {
    const query = @import("../query.zig");
    const graph = @import("../../api/graph.zig");
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-statement-expand");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer database.close();
    try database.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
    try seed(&database, "before", "old", .full_index);
    const active = database.getRange();
    const bounds = @import("../statement_read_fence.zig").RankedRead.rangeDigest(active.start, active.end);
    _ = try database.applyOrderedTimelineBaseline(.{
        .owner = .{ .lineage = @splat(7), .incarnation = database.statementBinding().domain().? },
        .term = 1,
        .index = 1,
        .predecessor = 0,
    }, @import("../statement_timeline.zig").Time.tick(1), bounds);

    var frontier = [_]graph.GraphFrontierItem{
        .{ .id = 17, .key = @constCast("root") },
        .{ .id = 19, .key = @constCast("new") },
    };
    const req = graph.GraphExpandRequest{
        .name = @constCast("links"),
        .index_name = @constCast("g"),
        .frontier = &frontier,
        .exclude_nodes = &.{},
        .exclude_edges = &.{},
        .params = .{ .direction = .out },
    };
    {
        const entry = database.core.index_manager.graphIndex("g").?;
        try std.testing.expect(entry.apply_mutex.tryLock());
        defer entry.apply_mutex.unlock();
        try std.testing.expectError(error.ReadUnavailable, query.executeStorageKernelGraphExpand(a, &database, "t", req));
    }
    var expanded = try query.executeStorageKernelGraphExpand(a, &database, "t", req);
    defer expanded.deinit(a);
    try std.testing.expectEqual(2, expanded.expansions.len);
    const first = expanded.expansions[0];
    try std.testing.expectEqual(17, first.frontier_id);
    try std.testing.expectEqual(1, first.graph_result.nodes.len);
    try std.testing.expectEqualStrings("old", first.graph_result.nodes[0].key);
    try std.testing.expectEqual(19, expanded.expansions[1].frontier_id);
    try std.testing.expectEqual(0, expanded.expansions[1].graph_result.nodes.len);
}

test "retained graph statement cut excludes replay before the first timeline baseline" {
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-before-baseline");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer database.close();
    try database.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
    try seed(&database, "before", "old", .full_index);

    var request = try @import("../../api/graph.zig").GraphEdgesRequest.init(a, "g", "root", .out);
    defer request.deinit(a);
    var scanned: ?usize = null;
    request.physical_scan_observation = &scanned;
    const entry = database.core.index_manager.graphIndex("g").?;
    {
        try std.testing.expect(entry.apply_mutex.tryLock());
        defer entry.apply_mutex.unlock();
        try std.testing.expectError(error.ReadUnavailable, database.getEdges(a, "g", "root", "cites", .out));
        try std.testing.expectError(error.ReadUnavailable, database.graphEdgesForInternalRead(a, request));
        try std.testing.expectEqual(@as(?usize, 0), scanned);
    }
    const direct = try database.getEdges(a, "g", "root", "cites", .out);
    defer @import("../../graph/graph.zig").GraphIndex.freeEdges(a, direct);
    try std.testing.expectEqual(1, direct.len);
    try std.testing.expectEqualStrings("old", direct[0].target);
    var routed = try database.graphEdgesForInternalRead(a, request);
    defer routed.deinit(a);
    try std.testing.expectEqual(1, routed.edges.len);
    try std.testing.expectEqualStrings("old", routed.edges[0].target);
    try std.testing.expect(entry.apply_mutex.tryLock());
    entry.apply_mutex.unlock();
}

test "retained graph statement cut rejects replay lag and busy projection before publishing any rows" {
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-statement-lag");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer database.close();
    try database.addIndex(.{ .name = "g", .kind = .graph, .config_json = "{}" });
    try seed(&database, "before", "old", .full_index);
    {
        const index = database.core.index_manager.graphIndex("g").?;
        try std.testing.expect(index.apply_mutex.tryLock());
        defer index.apply_mutex.unlock();
        try std.testing.expectError(error.ReadUnavailable, capture(&database, &.{"g"}));
    }
    try seed(&database, "after", "new", .write);
    try std.testing.expectError(error.ReadUnavailable, capture(&database, &.{"g"}));
    try database.catchUpPendingDerivedReplay();
    var recovered = try capture(&database, &.{"g"});
    defer recovered.deinit();
    var graph = try database.relationalGraphSnapshotPage(&recovered, a, .{ .index = "g", .key = "root", .edge_types = &.{"cites"} });
    defer graph.deinit(a);
    try graph.proof.validate();
    try std.testing.expectEqualStrings("new", graph.page.edges[0].target);
}

test "retained graph statement cut certifies selected empty graph durably across cold reopen" {
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-statement-empty");
    defer directory.cleanup();
    const options: db_mod.OpenOptions = .{ .start_index_workers = false, .start_optional_runtimes = false };
    {
        var database = try db_mod.DB.open(a, directory.path(), options);
        defer database.close();
        try database.addIndex(.{ .name = "empty", .kind = .graph, .config_json = "{}" });
        var pinned = try capture(&database, &.{"empty"});
        defer pinned.deinit();
        var graph = try database.relationalGraphSnapshotPage(&pinned, a, .{ .index = "empty", .key = "missing" });
        defer graph.deinit(a);
        try graph.proof.validate();
        try std.testing.expectEqual(@as(usize, 0), graph.page.edges.len);
        try std.testing.expect(graph.page.next_cursor == null);
    }
    {
        var reopened = try db_mod.DB.open(a, directory.path(), options);
        defer reopened.close();
        var pinned = try capture(&reopened, &.{"empty"});
        defer pinned.deinit();
        var graph = try reopened.relationalGraphSnapshotPage(&pinned, a, .{ .index = "empty", .key = "missing" });
        defer graph.deinit(a);
        try graph.proof.validate();
        try std.testing.expectEqual(@as(usize, 0), graph.page.edges.len);
    }
}

test "retained graph statement cut row readers use the captured TTL clock for relational and document rows" {
    const a = std.testing.allocator;
    inline for (.{ "relational", "document" }) |mode| {
        var directory = try directory_mod.TestDirectory.init("statement-ttl-clock");
        defer directory.cleanup();
        var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
        defer database.close();
        const schema = try std.fmt.allocPrint(a, "{{\"version\":1,\"storage_mode\":\"{s}\",\"default_type\":\"row\",\"ttl_duration_ns\":1000,\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"n\":{{\"type\":\"integer\"}},\"_timestamp\":{{\"type\":\"datetime\"}}}},\"additionalProperties\":false}}}}}}}}", .{mode});
        defer a.free(schema);
        try database.setSchemaJson(a, schema);
        try database.batch(.{ .timestamp_ns = 100, .writes = &.{.{ .key = "a", .value = "{\"n\":7}" }} });
        var pinned = try capture(&database, &.{});
        defer pinned.deinit();
        // A deterministic synthetic instant before expiration. Production
        // captures set this field exactly once from the owner clock.
        pinned.read_at_ns = 200;
        const options: types.ScanOptions = .{ .relational_query = .{ .fields = &.{"n"} } };
        if (comptime std.mem.eql(u8, mode, "relational")) {
            const reader = try database.openRelationalReadSessionAtSnapshot(a, "", "", options, &pinned);
            defer reader.deinit();
            var page = try reader.nextTypedPage(a, null, .{ .rows = 8 });
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 1), page.rows.len);
        } else {
            const reader = try database.openDocumentReadSessionAtSnapshot(a, "", "", options, &pinned);
            defer reader.deinit();
            var page = try reader.next(a, 8);
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 1), page.rows.len);
        }
    }
}

test "retained graph statement cut owns its physical root until the last fork and rejects a restored alias" {
    const t = std.testing;
    const a = t.allocator;
    const Protection = @import("../lsm_backend/mod.zig").WalProtection;
    inline for (.{ "relational", "document" }) |mode| {
        var original = try directory_mod.TestDirectory.init("snapshot-root");
        defer original.cleanup();
        var restored = try directory_mod.TestDirectory.init("snapshot-restored");
        defer restored.cleanup();
        // These replicas share durable ID, sequence and schema. Each has
        // its own physical files and DEK.
        var first = Protection.initForDirectory(t.io, &@splat(31), @splat(6));
        defer first.deinit();
        var second = Protection.initForDirectory(t.io, &@splat(32), @splat(6));
        defer second.deinit();
        var db = try db_mod.DB.open(a, original.path(), .{ .primary_backend = .{ .lsm = .{ .wal_protection = &first } }, .start_optional_runtimes = false, .start_index_workers = false });
        defer db.close();
        var alias = try db_mod.DB.open(a, restored.path(), .{ .primary_backend = .{ .lsm = .{ .wal_protection = &second } }, .start_optional_runtimes = false, .start_index_workers = false });
        defer alias.close();
        const schema = try std.fmt.allocPrint(a, "{{\"version\":1,\"storage_mode\":\"{s}\",\"default_type\":\"row\",\"document_schemas\":{{\"row\":{{\"schema\":{{\"type\":\"object\",\"properties\":{{\"n\":{{\"type\":\"integer\"}}}},\"additionalProperties\":false}}}}}}}}", .{mode});
        defer a.free(schema);
        for ([_]*db_mod.DB{ &db, &alias }) |owner| {
            try owner.setSchemaJson(a, schema);
            try owner.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"n\":1}" }} });
        }
        const source = db.core.primary_store_owner.lsmBackend().?.statementReadStats().?;
        const copy = alias.core.primary_store_owner.lsmBackend().?.statementReadStats().?;
        try t.expectEqual(source.store_id, copy.store_id);
        try t.expect(source.readers != copy.readers);
        const options: types.ScanOptions = .{ .relational_query = .{ .fields = &.{"n"}, .schema_version = 1 } };
        const open = if (comptime std.mem.eql(u8, mode, "relational")) db_mod.DB.openRelationalReadSessionAtSnapshot else db_mod.DB.openDocumentReadSessionAtSnapshot;
        {
            var cut = try capture(&db, &.{});
            var active = true;
            defer if (active) cut.deinit();
            try t.expectError(error.PreparedGenerationChanged, open(&alias, a, "", "", options, &cut));
            try t.expectEqual(0, copy.readers.load(.acquire));
            const reader = try open(&db, a, "", "", options, &cut);
            defer reader.deinit();
            var child = try cut.read.forkRead();
            var child_active = true;
            defer if (child_active) child.abort();
            try t.expectEqual(1, source.readers.load(.acquire));
            cut.deinit();
            active = false;
            // A child can still fork after the original owner closed.
            var descendant = try child.forkRead();
            defer descendant.abort();
            child.abort();
            child_active = false;
            try db.batch(.{ .writes = &.{.{ .key = "later", .value = "{\"n\":2}" }} });
            try t.expectEqual(1, source.readers.load(.acquire));
            var page = if (comptime std.mem.eql(u8, mode, "relational"))
                try reader.nextTypedPage(a, null, .{ .rows = 8 })
            else
                try reader.next(a, 8);
            defer page.deinit();
            try t.expectEqual(@as(usize, 1), page.rows.len);
        }
        try t.expectEqual(0, source.readers.load(.acquire));
        try t.expectEqual(0, copy.readers.load(.acquire));
        // A graph statement may also hand the same primary to a typed row
        // session, batch lookup or hierarchy reader. None can borrow the
        // replacement copy's grants or substitute its physical files.
        {
            var fence = (try db.tryStatementReadFence()) orelse return error.TestUnexpectedResult;
            defer fence.release();
            var cut = try db.captureCypherSelectedSnapshot(a, &fence, &.{}, 1, .{});
            var active = true;
            defer if (active) cut.deinit();
            fence.release();
            const open_cypher = if (comptime std.mem.eql(u8, mode, "relational")) db_mod.DB.openCypherPinnedRelationalSession else db_mod.DB.openCypherPinnedDocumentSession;
            try t.expectError(error.PreparedGenerationChanged, open_cypher(&alias, a, &cut, "", "", options));
            try t.expectError(error.PreparedGenerationChanged, alias.getCypherPinnedDocuments(a, &cut, &.{"a"}, options));
            try t.expectError(error.PreparedGenerationChanged, alias.cypherPinnedAdjacencyRoutes(a, &cut));
            try t.expectError(error.PreparedGenerationChanged, alias.graphEdgesForCypherPinnedSnapshot(a, &cut, "_hierarchy", "a", &.{}, .out, null, .{ .max_edges = 8, .max_owned_bytes = 4096 }));
            try t.expectEqual(0, copy.readers.load(.acquire));
            const reader = try open_cypher(&db, a, &cut, "", "", options);
            defer reader.deinit();
            try t.expectEqual(1, source.readers.load(.acquire));
            const gate = &db.local_execution.row_policy_gate;
            try gate.beginPreparing(.disabled);
            try t.expect(!gate.quiesced());
            try t.expectError(error.RowPolicyCatalogChanged, db.getCypherPinnedDocuments(a, &cut, &.{"a"}, options));
            try t.expectError(error.RowPolicyCatalogChanged, db.cypherPinnedAdjacencyRoutes(a, &cut));
            cut.deinit();
            active = false;
            try t.expectEqual(1, source.readers.load(.acquire));
            if (comptime std.mem.eql(u8, mode, "relational")) {
                try t.expectError(error.RowPolicyCatalogChanged, reader.nextTypedPage(a, null, .{ .rows = 8 }));
            } else {
                try t.expectError(error.RowPolicyCatalogChanged, reader.next(a, 8));
            }
        }
        try t.expect(db.local_execution.row_policy_gate.quiesced());
        try t.expectEqual(0, source.readers.load(.acquire));
        try t.expectEqual(0, copy.readers.load(.acquire));
    }
}

test "retained graph statement cut raw admission drains existing calls and rejects new calls throughout policy activation" {
    const a = std.testing.allocator;
    var directory = try directory_mod.TestDirectory.init("graph-raw-policy-admission");
    defer directory.cleanup();
    var database = try db_mod.DB.open(a, directory.path(), .{ .start_index_workers = false, .start_optional_runtimes = false });
    defer database.close();
    const gate = &database.local_execution.row_policy_gate;
    {
        var raw = try database.beginRawGraphReadLease();
        defer raw.release();
        try raw.check();
        try gate.beginPreparing(.disabled);
        try std.testing.expect(!gate.quiesced());
        try std.testing.expectError(error.RowPolicyUnsupported, database.beginRawGraphReadLease());
        const query = @import("../query.zig");
        try std.testing.expectError(error.RowPolicyUnsupported, query.executeStorageKernelGraphExpand(a, &database, "t", .{
            .name = @constCast("g"),
            .index_name = @constCast("g"),
            .frontier = &.{},
            .exclude_nodes = &.{},
            .exclude_edges = &.{},
            .params = .{},
        }));
        try std.testing.expectError(error.RowPolicyUnsupported, query.executeStorageKernelGraphHydrate(a, &database, .{ .keys = &.{}, .include_hits = false }));
        try std.testing.expectError(error.RowPolicyUnsupported, query.executeStorageKernelGraphEdges(a, &database, .{ .index_name = @constCast("g"), .key = @constCast("root"), .direction = .out }));
        try std.testing.expectError(error.RowPolicyUnsupported, database.graphHydrateKeysForInternalRead(a, .{}, &.{}));
        try std.testing.expectError(error.RowPolicyUnsupported, database.searchGraph(a, .{}, .{ .query_type = .neighbors, .index_name = "g", .start_nodes = .{ .keys = &.{"root"} } }, null));
        // Preparation revokes stale raw results, even while the physical
        // lease still prevents the new policy from publishing.
        try std.testing.expectError(error.RowPolicyCatalogChanged, raw.check());
        try std.testing.expect(!gate.quiesced());
    }
    try std.testing.expect(gate.quiesced());
}

test "retained graph statement cut gates encrypted owner probes on visibility, generation and replay" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const T = @import("../statement_timeline.zig").Time;
    const snapshots = @import("../snapshot_retention.zig");
    var directory = try directory_mod.TestDirectory.init("graph-owner-visibility");
    defer directory.cleanup();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"writer","keys":[{"id":"writer","key":"1122334455667788990011223344556677889900112233445566778899001122"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(key_path);
    var ring = @import("../../common/secret_keyring.zig").Keyring{ .alloc = a, .io = io, .path = key_path };
    var options: db_mod.OpenOptions = .{
        .identity_namespace = .{ .table_id = 7, .shard_id = 1, .range_id = 3 },
        .start_optional_runtimes = false,
        .start_index_workers = false,
    };
    options.primary_backend.lsm.directory_key = .{ .io = io, .owner = "graph-owner", .provider = ring.provider(), .index_format = .graph };
    var database = try db_mod.DB.open(a, directory.path(), options);
    defer database.close();
    try database.addIndex(.{ .name = "g", .kind = .graph, .coverage_generation = 42, .config_json = "{}" });
    try seed(&database, "before", "old", .full_index);

    const physical = database.core.primary_store_owner.lsmBackend().?.statementReadStats().?;
    const owner = @import("apply_receipts.zig").visibility.Owner{ .lineage = @splat(1), .incarnation = database.statementBinding().domain().? };
    const active = database.core.byteRange();
    const bounds = @import("../statement_read_fence.zig").RankedRead.rangeDigest(active.start, active.end);
    _ = try database.applyOrderedTimelineBaseline(.{ .owner = owner, .term = 1, .index = 1, .predecessor = 0 }, T.tick(1), bounds);
    const identity = database.core.index_manager.coverageIdentityForIndex("g").?;
    var request = try @import("../../api/graph.zig").GraphEdgesRequest.init(a, "g", "root", .out);
    defer request.deinit(a);
    var incomplete = request;
    incomplete.tensor_program = null;
    try std.testing.expectError(error.InvalidQueryRequest, database.graphEdgesForInternalRead(a, incomplete));
    {
        var result = try database.graphEdgesForInternalRead(a, request);
        defer result.deinit(a);
        try std.testing.expectEqual(1, result.edges.len);
        try std.testing.expectEqualStrings("old", result.edges[0].target);
        const incoming = try database.graphHasIncomingEdgesForInternalRead(a, "g", &.{ "old", "new" }, identity, null);
        defer a.free(incoming);
        try std.testing.expectEqualSlices(bool, &.{ true, false }, incoming);
    }
    {
        const entry = database.core.index_manager.graphIndex("g").?;
        try std.testing.expect(entry.apply_mutex.tryLock());
        defer entry.apply_mutex.unlock();
        var observed: ?usize = null;
        var busy = request;
        busy.physical_scan_observation = &observed;
        try std.testing.expectError(error.ReadUnavailable, database.graphEdgesForInternalRead(a, busy));
        try std.testing.expectEqual(@as(?usize, 0), observed);
        try std.testing.expectError(error.ReadUnavailable, database.graphHasIncomingEdgesForInternalRead(a, "g", &.{"old"}, identity, null));
    }
    var stale = request;
    stale.identity_read_generation = (try database.currentIdentityReadGenerationForRequest(null)) +% 1;
    try std.testing.expectError(error.IdentityReadGenerationChanged, database.graphEdgesForInternalRead(a, stale));
    try std.testing.expectError(error.IdentityReadGenerationChanged, database.graphHasIncomingEdgesForInternalRead(a, "g", &.{"old"}, identity, stale.identity_read_generation));
    const Probe = struct {
        fn check(ptr: *const anyopaque) anyerror!void {
            const readers: *const snapshots.Readers = @ptrCast(@alignCast(ptr));
            if (readers.load(.acquire) != 0) return error.Canceled;
        }
    };
    try std.testing.expectEqual(0, physical.readers.load(.acquire));
    var canceled = request;
    canceled.cancellation = .{ .ptr = physical.readers, .check_fn = Probe.check };
    try std.testing.expectError(error.Canceled, database.graphEdgesForInternalRead(a, canceled));
    try std.testing.expectEqual(0, physical.readers.load(.acquire));

    // Commits close their own instant. Keep an earlier vote unresolved so
    // the new row floor has no readable interval until the abort applies.
    const Timeline = struct {
        const receipts = @import("apply_receipts.zig");
        fn apply(db: *db_mod.DB, bound: receipts.visibility.Owner, index: u64, command: receipts.visibility.Command) !void {
            db.core.lockApply();
            defer db.core.unlockApply();
            var write = try db.core.store.beginWriteTxn();
            errdefer write.abort();
            _ = try receipts.stageVisibility(&write, .{
                .owner = bound,
                .term = 1,
                .index = index,
                .predecessor = index - 1,
            }, command);
            try write.commit();
        }
    };
    const vote_id: [16]u8 = @splat(23);
    try Timeline.apply(&database, owner, 2, .{ .prepare = .{
        .id = vote_id,
        .vote = .{ .physical = 1, .dependency = T.tick(1), .proposed = T.tick(2) },
    } });
    try database.applyTimelineRows(&.{.{ .key = "root", .value =
        \\{"phase":"after","_edges":{"g":{"cites":[{"target":"new","weight":2.5}]}}}
    }}, &.{}, .{
        .entry = .{ .owner = owner, .term = 1, .index = 3, .predecessor = 2 },
        .assignment = .{ .physical = 1, .dependency = T.tick(2), .proposed = T.tick(3) },
    }, false);
    try std.testing.expectError(error.IndexRebuilding, database.graphEdgesForInternalRead(a, request));
    try std.testing.expectError(error.IndexRebuilding, database.graphHasIncomingEdgesForInternalRead(a, "g", &.{"old"}, identity, null));
    try std.testing.expectError(error.IndexRebuilding, database.graphHydrateKeysForInternalRead(a, .{}, &.{"old"}));
    try Timeline.apply(&database, owner, 4, .{ .resolve = .{ .id = vote_id, .commit = null } });
    // Once visible, the newer primary still cannot serve old edge data.
    try std.testing.expectError(error.ReadUnavailable, database.graphEdgesForInternalRead(a, request));
    try std.testing.expectError(error.ReadUnavailable, database.graphHasIncomingEdgesForInternalRead(a, "g", &.{"old"}, identity, null));
    try std.testing.expectError(error.ReadUnavailable, database.getEdges(a, "g", "root", "cites", .out));
    try std.testing.expectError(error.ReadUnavailable, database.traverseEdges(a, "g", "root", .{}));
    try std.testing.expectError(error.ReadUnavailable, database.findShortestPathWithOptions(a, "g", "root", "old", .{}));
    try std.testing.expectError(error.ReadUnavailable, database.findKShortestPathsWithOptions(a, "g", "root", "old", 2, .{}));
    try database.catchUpPendingDerivedReplay();
    var batched = request;
    var keys = [_][]const u8{"root"};
    batched.keys = &keys;
    batched.allow_partial_keys = true;
    var after = try database.graphEdgesForInternalRead(a, batched);
    defer after.deinit(a);
    try std.testing.expectEqual(1, after.edges.len);
    try std.testing.expectEqualStrings("new", after.edges[0].target);
    const incoming = try database.graphHasIncomingEdgesForInternalRead(a, "g", &.{ "old", "new" }, identity, null);
    defer a.free(incoming);
    try std.testing.expectEqualSlices(bool, &.{ false, true }, incoming);
    {
        const paths = @import("../../graph/paths.zig");
        const direct = try database.getEdges(a, "g", "root", "cites", .out);
        defer @import("../../graph/graph.zig").GraphIndex.freeEdges(a, direct);
        try std.testing.expectEqual(1, direct.len);
        try std.testing.expectEqualStrings("new", direct[0].target);
        const traversal = try database.traverseEdges(a, "g", "root", .{ .direction = .out, .max_depth = 1 });
        defer @import("../../graph/traversal.zig").freeOwnedResults(a, traversal);
        try std.testing.expectEqual(1, traversal.len);
        try std.testing.expectEqualStrings("new", traversal[0].key);
        const via = try database.findShortestPathWithOptions(a, "g", "new", "root", .{ .direction = .in }) orelse return error.TestUnexpectedResult;
        defer paths.freePath(a, via);
        try std.testing.expectEqualStrings("root", via.nodes[1]);
        const candidates = try database.findKShortestPathsWithOptions(a, "g", "root", "new", 2, .{ .direction = .both });
        defer paths.freePaths(a, candidates);
        try std.testing.expectEqual(1, candidates.len);
        try std.testing.expectEqualStrings("new", candidates[0].nodes[1]);
    }
    try std.testing.expectEqual(0, physical.readers.load(.acquire));

    // Revoke between admission and delivery without a timing race.
    const Revoke = struct {
        const Gate = @import("row_policy_gate.zig").Gate;
        fn filter(ptr: ?*anyopaque, allocator: std.mem.Allocator, nodes: []const @import("../../graph/node_admission.zig").NodeRef) anyerror![]bool {
            const gate: *Gate = @ptrCast(@alignCast(ptr.?));
            if (gate.currentPhase() == .disabled) try gate.beginPreparing(.disabled);
            const result = try allocator.alloc(bool, nodes.len);
            @memset(result, true);
            return result;
        }
    };
    const gate = &database.local_execution.row_policy_gate;
    try std.testing.expectError(error.RowPolicyCatalogChanged, database.findShortestPathWithOptions(a, "g", "root", "new", .{
        .node_admission = .{ .ctx = gate, .filter_many = Revoke.filter },
    }));
    try std.testing.expect(gate.quiesced());
    try std.testing.expectEqual(0, physical.readers.load(.acquire));
}
