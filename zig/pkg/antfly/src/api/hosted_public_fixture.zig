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

//! Public document workloads need actual enrolled data voters, including
//! while a statement timeline is being installed or split.
const std = @import("std");
const http = @import("../raft/transport/http_common.zig");
const platform = @import("antfly_platform");
const client_mod = @import("http_client.zig");
const http_server = @import("http_server.zig");
const system_catalog = @import("antfly_local_sources").system_catalog_domain;
const fixture = @import("sql/testing/owner_test_fixture.zig");

pub const Context = fixture.Context;
pub const run = fixture.run;

pub fn publicClient(ctx: *Context) client_mod.ApiHttpClient {
    return client_mod.ApiHttpClient.init(ctx.alloc, .{
        .ptr = ctx,
        .vtable = &.{ .execute = authorized },
        .clock_io = ctx.transport.clock_io,
    });
}

fn authorized(ptr: *anyopaque, alloc: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
    const ctx: *Context = @ptrCast(@alignCast(ptr));
    var req = request;
    const headers = try std.mem.concat(alloc, http.RequestHeader, &.{ request.headers, ctx.headers });
    defer alloc.free(headers);
    req.headers = headers;
    const response = try ctx.transport.execute(alloc, req);
    if (response.status >= 400 and response.status != 404) {
        std.debug.print("hosted public request {s} {s} returned {d} {s}\n", .{
            @tagName(req.method), req.uri, response.status, response.body[0..@min(512, response.body.len)],
        });
    }
    return response;
}

pub const Placement = struct {
    table_id: u64,
    group_id: u64,
    name: []u8,
};

/// A 202 response is durable admission. Observe the committed table ID
/// and activation instead of retrying CREATE or parsing a pending reply
/// as a complete TableStatus.
pub fn createDocs(ctx: *Context, description: []const u8) !Placement {
    return createDocumentTable(ctx, "docs", description);
}

fn createDocumentTable(ctx: *Context, name: []const u8, description: []const u8) !Placement {
    const a = ctx.alloc;
    var client = publicClient(ctx);
    const body = try @import("test_contract_helpers.zig").encodeCreateTableRequest(a, description);
    defer a.free(body);
    var created = try client.createTable(ctx.base, name, body);
    defer created.deinit(a);
    if (created.status != 200 and created.status != 202) {
        std.debug.print("create {s} returned {d} {s}\n", .{ name, created.status, created.body });
        return error.UnexpectedTableCreateResponse;
    }
    const svc = ctx.metadata.server.svc;
    const source = http_server.StatusSource.fromMetadataHttpService(svc);
    const expires = platform.time.monotonicNs() +| 60 * std.time.ns_per_s;
    const raw = try source.systemCatalog(a, .{ .deadline_ns = expires }, .{ .resolve = try system_catalog.Target.parse(name) });
    defer a.free(raw);
    var result = try std.json.parseFromSlice(?system_catalog.ResolvedTable, a, raw, .{});
    defer result.deinit();
    const table = result.value orelse return error.TableNotFound;
    while (platform.time.monotonicNs() < expires) {
        try ctx.checkDrivers();
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        for (snapshot.tables) |entry| {
            if (entry.table_id != table.table_id or entry.statement_timeline == null) continue;
            if (!entry.requires_statement_timeline) return error.MissingStatementTimelineRequirement;
            try std.testing.expectEqualStrings(table.name, entry.name);
            for (snapshot.ranges) |range| {
                if (range.table_id != table.table_id) continue;
                var detail = try client.fetchTable(ctx.base, name);
                defer detail.deinit(a);
                var status = try std.json.parseFromSlice(struct { name: []const u8 }, a, detail.body, .{ .ignore_unknown_fields = true });
                defer status.deinit();
                try std.testing.expectEqualStrings(name, status.value.name);
                return .{ .table_id = table.table_id, .group_id = range.group_id, .name = try a.dupe(u8, table.name) };
            }
            return error.MissingInitialRange;
        }
        try ctx.io.sleep(.fromMilliseconds(20), .awake);
    }
    return error.StatementActivationTimeout;
}

const metadata_openapi = @import("antfly_metadata_openapi");
const test_contract_helpers = @import("test_contract_helpers.zig");

test "public api split integration uses distributed global text stats for bm25 and significant_terms" {
    try run(struct {
        pub fn whileMounted(_: *@This(), ctx: *Context) !void {
            var client = publicClient(ctx);
            const base_uri = ctx.base;
            const docs = try createDocs(ctx, "split stats docs");
            defer ctx.alloc.free(docs.name);
            const svc = ctx.metadata.server.svc;
            const split_body = try std.fmt.allocPrint(ctx.alloc, "{{\"transition_id\":39011,\"source_group_id\":{d},\"destination_group_id\":3912,\"split_key\":\"doc:m\"}}", .{docs.group_id});
            defer ctx.alloc.free(split_body);
            var metadata_client = ctx.catalogClient();
            try ctx.data.runStoreStatusRoundOnly();
            // Submit once, under a stale remote routing cache. Permit
            // subsequent control rounds to acquire a fresh catalog cut.
            {
                ctx.data.setRemoteMetadataFetchErrorForTest(error.NotLeader);
                defer ctx.data.setRemoteMetadataFetchErrorForTest(null);
                try metadata_client.requestTableSplit(ctx.metadata_uri, docs.name, split_body);
            }
            const deadline = platform.time.monotonicNs() +| 90 * std.time.ns_per_s;
            while (platform.time.monotonicNs() < deadline) {
                try ctx.checkDrivers();
                const ranges = try svc.listProjectedRanges(ctx.alloc);
                defer svc.freeProjectedRanges(ctx.alloc, ranges);
                const splits = try svc.listProjectedSplitTransitions(ctx.alloc);
                defer svc.freeProjectedSplitTransitions(ctx.alloc, splits);
                var left = false;
                var right = false;
                for (ranges) |range| {
                    if (range.table_id != docs.table_id) continue;
                    if (range.group_id == docs.group_id) left = std.mem.eql(u8, range.end_key orelse "", "doc:m");
                    if (range.group_id == 3912) right = std.mem.eql(u8, range.start_key, "doc:m");
                }
                if (left and right and splits.len == 0) break;
                try ctx.io.sleep(.fromMilliseconds(25), .awake);
            } else return error.SplitPublicationTimeout;

            const batch_body = try test_contract_helpers.normalizeBatchRequest(ctx.alloc,
                \\{"inserts":{
                \\"doc:a":{"title":"left-heavy","body":"alpha alpha alpha alpha alpha rareleft"},
                \\"doc:b":{"title":"left-1","body":"alpha"},
                \\"doc:c":{"title":"left-2","body":"alpha"},
                \\"doc:d":{"title":"left-3","body":"alpha"},
                \\"doc:e":{"title":"left-4","body":"alpha"},
                \\"doc:z":{"title":"right","body":"alpha rareright"}},"sync_level":"full_text"}
            );
            defer ctx.alloc.free(batch_body);
            var batch = try client.fetchBatch(base_uri, "docs", batch_body);
            defer batch.deinit(ctx.alloc);
            var parsed_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, ctx.alloc, batch.body, .{});
            defer parsed_batch.deinit();
            try std.testing.expectEqual(@as(i64, 6), parsed_batch.value.inserted.?);

            const bm25_query_body = try test_contract_helpers.encodeMatchQueryRequest(ctx.alloc, "body", "alpha", &.{ "title", "body" }, 6);
            defer ctx.alloc.free(bm25_query_body);
            var bm25_query = try client.fetchQuery(base_uri, "docs", bm25_query_body);
            defer bm25_query.deinit(ctx.alloc);
            var bm25_query_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, ctx.alloc, bm25_query.body, .{});
            defer bm25_query_responses.deinit();

            try std.testing.expectEqual(@as(usize, 1), bm25_query_responses.value.responses.?.len);
            const bm25_result = bm25_query_responses.value.responses.?[0];
            try std.testing.expectEqual(@as(u64, 6), bm25_result.hits.?.total.?.value);
            try std.testing.expectEqualStrings("doc:a", bm25_result.hits.?.hits.?[0]._id);

            const significant_terms_body = try ctx.alloc.dupe(u8,
                \\{"full_text_search":{"query":"body:rareleft OR body:rareright"},"fields":["title","body"],"limit":6,"aggregations":{"sig_body":{"type":"significant_terms","field":"body","size":4,"background_filter":{"match":{"body":"alpha"}}}}}
            );
            defer ctx.alloc.free(significant_terms_body);
            var significant_terms_query = try client.fetchQuery(base_uri, "docs", significant_terms_body);
            defer significant_terms_query.deinit(ctx.alloc);
            const SignificantTermsBucket = struct {
                key: []const u8,
                bg_count: ?i64 = null,
                score: ?f64 = null,
            };
            const SignificantTermsAggregation = struct {
                buckets: []const SignificantTermsBucket,
            };
            const SignificantTermsQueryResult = struct {
                aggregations: std.json.ArrayHashMap(SignificantTermsAggregation),
            };
            const SignificantTermsQueryResponses = struct {
                responses: []const SignificantTermsQueryResult,
            };
            var significant_terms_responses = try std.json.parseFromSlice(SignificantTermsQueryResponses, ctx.alloc, significant_terms_query.body, .{ .ignore_unknown_fields = true });
            defer significant_terms_responses.deinit();

            try std.testing.expectEqual(@as(usize, 1), significant_terms_responses.value.responses.len);
            const sig_body = significant_terms_responses.value.responses[0].aggregations.map.get("sig_body").?;

            const buckets = sig_body.buckets;
            var saw_rareleft = false;
            var saw_rareright = false;
            for (buckets) |bucket| {
                const key = bucket.key;
                const bg_count = bucket.bg_count orelse return error.TestUnexpectedResult;
                const score = bucket.score orelse return error.TestUnexpectedResult;
                if (std.mem.eql(u8, key, "rareleft")) {
                    saw_rareleft = true;
                    try std.testing.expectEqual(@as(i64, 1), bg_count);
                    try std.testing.expectApproxEqAbs(@as(f64, 0.5 * std.math.log2(3.0)), score, 0.0001);
                } else if (std.mem.eql(u8, key, "rareright")) {
                    saw_rareright = true;
                    try std.testing.expectEqual(@as(i64, 1), bg_count);
                    try std.testing.expectApproxEqAbs(@as(f64, 0.5 * std.math.log2(3.0)), score, 0.0001);
                }
            }
            try std.testing.expect(saw_rareleft);
            try std.testing.expect(saw_rareright);
        }
    });
}

// CREATE INDEX acknowledges the catalog transition before all of the
// voters have opened the new schema. This scenario tests the first routed
// transaction on the installed index, without replaying a failed request.
fn awaitVoterIndex(ctx: *Context, placement: Placement, name: []const u8, voters: usize) !void {
    const svc = ctx.metadata.server.svc;
    const deadline = platform.time.monotonicNs() +| 30 * std.time.ns_per_s;
    var ready: usize = 0;
    while (platform.time.monotonicNs() < deadline) {
        try ctx.checkDrivers();
        var snapshot = try svc.adminSnapshot();
        defer svc.freeAdminSnapshot(&snapshot);
        ready = 0;
        stores: for (snapshot.stores) |store| {
            for (store.runtime_statuses) |report| {
                if (report.table_id != placement.table_id or report.group_id != placement.group_id) continue;
                for (report.indexes) |index| if (std.mem.eql(u8, index.name, name)) {
                    ready += 1;
                    continue :stores;
                };
            }
        }
        if (ready == voters) return;
        try ctx.io.sleep(.fromMilliseconds(50), .awake);
    }
    std.debug.print("index {s} group={d} ready on {d}/{d} stores\n", .{ name, placement.group_id, ready, voters });
    return error.VoterIndexTimeout;
}

test "public api multi-node integration routes CRUD from a non-host node" {
    try run(struct {
        pub const three_voters = true;

        pub fn whileMounted(_: *@This(), ctx: *Context) !void {
            const first = try ctx.createEnrolledDataVoter(10);
            defer first.destroy(ctx.alloc);
            const second = try ctx.createEnrolledDataVoter(11);
            defer second.destroy(ctx.alloc);
            const docs = try createDocs(ctx, "api multi-node docs");
            defer ctx.alloc.free(docs.name);
            _ = try @import("hosted_self_fk_integration_test.zig").awaitThreeVoters(ctx.io, ctx.data, .{ first, second }, docs.group_id);
            const gateway = try ctx.createEnrolledDataVoter(12);
            defer gateway.destroy(ctx.alloc);
            const client_base = try gateway.server.baseUri(ctx.alloc);
            defer ctx.alloc.free(client_base);
            const gateway_groups = gateway.server.data_raft orelse return error.MissingDataRuntime;
            try std.testing.expect(gateway_groups.raftStatus(docs.group_id) == null);
            var client = publicClient(ctx);

            const schema_body = try test_contract_helpers.encodeSchemaUpdateRequest(ctx.alloc);
            defer ctx.alloc.free(schema_body);
            var updated_schema = try client.updateTableSchema(client_base, "docs", schema_body);
            defer updated_schema.deinit(ctx.alloc);
            var parsed_updated_schema = try std.json.parseFromSlice(metadata_openapi.TableStatus, ctx.alloc, updated_schema.body, .{});
            defer parsed_updated_schema.deinit();
            try std.testing.expect(parsed_updated_schema.value.schema != null);
            try std.testing.expect(parsed_updated_schema.value.schema.?.document_schemas != null);
            try std.testing.expectEqual(@as(?u32, 1), parsed_updated_schema.value.schema.?.version);
            if (parsed_updated_schema.value.migration) |migration| {
                try std.testing.expectEqualStrings("rebuilding", migration.state);
                try std.testing.expectEqual(@as(?u32, 0), migration.read_schema.version);
            }

            // A fast background rebuild may retire v0 before the first GET.
            // Observe completion from the gateway before changing the next index.
            const cutover = platform.time.monotonicNs() +| 60 * std.time.ns_per_s;
            while (platform.time.monotonicNs() < cutover) {
                try ctx.checkDrivers();
                var detail = try client.fetchTable(client_base, "docs");
                defer detail.deinit(ctx.alloc);
                var table = try std.json.parseFromSlice(metadata_openapi.TableStatus, ctx.alloc, detail.body, .{});
                defer table.deinit();
                try std.testing.expectEqual(@as(?u32, 1), table.value.schema.?.version);
                try std.testing.expect(table.value.indexes.map.get("full_text_index_v1") != null);
                if (table.value.migration == null) {
                    try std.testing.expect(table.value.indexes.map.get("full_text_index_v0") == null);
                    break;
                }
                try std.testing.expectEqualStrings("rebuilding", table.value.migration.?.state);
                try std.testing.expectEqual(@as(?u32, 0), table.value.migration.?.read_schema.version);
                try ctx.io.sleep(.fromMilliseconds(50), .awake);
            } else return error.GatewaySchemaCutoverTimeout;

            var indexes_after_schema = try client.fetchTableIndexes(client_base, "docs");
            defer indexes_after_schema.deinit(ctx.alloc);
            var parsed_indexes_after_schema = try std.json.parseFromSlice([]metadata_openapi.IndexStatus, ctx.alloc, indexes_after_schema.body, .{});
            defer parsed_indexes_after_schema.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_indexes_after_schema.value.len);
            const full_text_v1 = switch (parsed_indexes_after_schema.value[0].config) {
                .created_full_text_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            try std.testing.expectEqualStrings("full_text_index_v1", full_text_v1.name);

            const index_body = try test_contract_helpers.encodeCreateIndexRequest(ctx.alloc, "embed_idx");
            defer ctx.alloc.free(index_body);
            var created_index = try client.createTableIndex(client_base, "docs", "embed_idx", index_body);
            defer created_index.deinit(ctx.alloc);

            var indexes = try client.fetchTableIndexes(client_base, "docs");
            defer indexes.deinit(ctx.alloc);
            var parsed_indexes = try std.json.parseFromSlice([]metadata_openapi.IndexStatus, ctx.alloc, indexes.body, .{});
            defer parsed_indexes.deinit();
            try std.testing.expectEqual(@as(usize, 2), parsed_indexes.value.len);
            try awaitVoterIndex(ctx, docs, "embed_idx", 3);
            _ = try @import("hosted_self_fk_integration_test.zig").awaitThreeVoters(ctx.io, ctx.data, .{ first, second }, docs.group_id);

            // The next requests assert row and full-text visibility through
            // a different node. A proposal receipt cannot guarantee either.
            const batch_body = try test_contract_helpers.normalizeBatchRequest(ctx.alloc,
                \\{"sync_level":"full_text","inserts":{"doc:a":{"title":"alpha","body":"hello remote world"},"doc:b":{"title":"beta","body":"secondary remote document"}}}
            );
            defer ctx.alloc.free(batch_body);
            var batch = try client.fetchBatch(client_base, "docs", batch_body);
            defer batch.deinit(ctx.alloc);
            var parsed_batch = try std.json.parseFromSlice(metadata_openapi.BatchResponse, ctx.alloc, batch.body, .{});
            defer parsed_batch.deinit();
            try std.testing.expectEqual(@as(i64, 2), parsed_batch.value.inserted.?);

            var lookup = try client.fetchLookup(client_base, "docs", "doc:a", null);
            defer lookup.deinit(ctx.alloc);
            var parsed_lookup = try @import("antfly-json").parseFromSlice(struct { title: []const u8 }, ctx.alloc, lookup.body, .{ .ignore_unknown_fields = true });
            defer parsed_lookup.deinit();
            try std.testing.expectEqualStrings("alpha", parsed_lookup.value.title);

            const query_body = try test_contract_helpers.encodeMatchQueryRequestWithFlags(
                ctx.alloc,
                "body",
                "remote",
                &.{ "title", "body" },
                10,
                true,
                true,
            );
            defer ctx.alloc.free(query_body);
            var query = try client.fetchQuery(client_base, "docs", query_body);
            defer query.deinit(ctx.alloc);
            var query_responses = try std.json.parseFromSlice(metadata_openapi.QueryResponses, ctx.alloc, query.body, .{});
            defer query_responses.deinit();
            const query_result = query_responses.value.responses.?[0];
            try std.testing.expectEqual(@as(u64, 2), query_result.hits.?.total.?.value);
            try std.testing.expect(query_result.profile != null);

            const delete_body = try test_contract_helpers.normalizeBatchRequest(ctx.alloc, "{\"sync_level\":\"write\",\"deletes\":[\"doc:a\"]}");
            defer ctx.alloc.free(delete_body);
            var deleted = try client.fetchBatch(client_base, "docs", delete_body);
            defer deleted.deinit(ctx.alloc);
            var parsed_deleted = try std.json.parseFromSlice(metadata_openapi.BatchResponse, ctx.alloc, deleted.body, .{});
            defer parsed_deleted.deinit();
            try std.testing.expectEqual(@as(i64, 1), parsed_deleted.value.deleted.?);
            var missing = try client.fetchLookupResponse(client_base, "docs", "doc:a", null);
            defer missing.deinit(ctx.alloc);
            try std.testing.expectEqual(@as(u16, 404), missing.status);

            var dropped_index = try client.deleteTableIndex(client_base, "docs", "embed_idx");
            defer dropped_index.deinit(ctx.alloc);

            var indexes_after_drop = try client.fetchTableIndexes(client_base, "docs");
            defer indexes_after_drop.deinit(ctx.alloc);
            var parsed_indexes_after_drop = try std.json.parseFromSlice([]metadata_openapi.IndexStatus, ctx.alloc, indexes_after_drop.body, .{});
            defer parsed_indexes_after_drop.deinit();
            try std.testing.expectEqual(@as(usize, 1), parsed_indexes_after_drop.value.len);
            const remaining_full_text_v1 = switch (parsed_indexes_after_drop.value[0].config) {
                .created_full_text_index => |config| config,
                else => return error.TestExpectedEqual,
            };
            try std.testing.expectEqualStrings("full_text_index_v1", remaining_full_text_v1.name);

            var stable_table_detail = try client.fetchTable(client_base, "docs");
            defer stable_table_detail.deinit(ctx.alloc);
            var parsed_stable_table_detail = try std.json.parseFromSlice(metadata_openapi.TableStatus, ctx.alloc, stable_table_detail.body, .{});
            defer parsed_stable_table_detail.deinit();
            // A foreground write establishes query visibility on the routed replica;
            // it does not certify that every replica has completed schema backfill.
            // Keep both generations until the migration's normal readiness quorum can
            // safely publish cutover.
            try std.testing.expect(parsed_stable_table_detail.value.migration == null);
            try std.testing.expect(parsed_stable_table_detail.value.indexes.map.get("full_text_index_v0") == null);
            try std.testing.expect(parsed_stable_table_detail.value.indexes.map.get("full_text_index_v1") != null);
            try std.testing.expect(parsed_stable_table_detail.value.indexes.map.get("embed_idx") == null);
            try std.testing.expect(gateway_groups.raftStatus(docs.group_id) == null);
            for ([_]*@TypeOf(first.*){ first, second, gateway }) |peer| {
                try peer.raft_driver.checkFailure();
                try peer.control_driver.checkFailure();
            }
        }
    });
}

test "public api joins share a statement across mounted document tables" {
    try run(struct {
        pub fn whileMounted(_: *@This(), ctx: *Context) !void {
            const documents = @import("public_document_fixture.zig");
            for ([_][]const u8{ "docs", "customers", "addresses" }) |name| {
                const placement = try createDocumentTable(ctx, name, name);
                ctx.alloc.free(placement.name);
            }
            var client = publicClient(ctx);
            try documents.seed(&client, ctx.base);
            try documents.associate(&client, ctx.base);
            try documents.expectJoins(&client, ctx.base);
            try ctx.checkDrivers();
        }
    });
}
