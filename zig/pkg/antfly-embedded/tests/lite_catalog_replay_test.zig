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

// Run with ANTFLY_LITE_TEST_BINARY set to an absolute path to antfly. Each
// invocation starts a fresh Lite process on loopback port 18425. Run trials
// in separate containers with an external timeout that also bounds stuck I/O.
const std = @import("std");
const io = std.testing.io;
const a = std.heap.c_allocator;
const root = "http://127.0.0.1:18425/db/v1/tables/";

const Server = struct {
    client: std.http.Client = .{ .allocator = a, .io = io },
    buffer: [64 * 1024]u8 = undefined,

    fn request(s: *Server, path: []const u8, body: ?[]const u8, retained: bool) !struct { status: u16, body: []const u8 } {
        const url = try std.mem.concat(a, u8, &.{ root, path });
        defer a.free(url);
        var output = std.Io.Writer.fixed(&s.buffer);
        const headers = [_]std.http.Header{
            .{ .name = "Content-Type", .value = if (std.mem.endsWith(u8, path, "/merge")) "application/vnd.antfly.scoped-merge.v1+json" else "application/json" },
            .{ .name = "Prefer", .value = "retained-snapshot" },
        };
        const result = try s.client.fetch(.{ .location = .{ .url = url }, .payload = body, .method = if (body != null) .POST else .GET, .extra_headers = headers[0..if (retained) @as(usize, 2) else 1], .response_writer = &output });
        return .{ .status = @backingInt(result.status), .body = output.buffered() };
    }

    fn post(s: *Server, path: []const u8, body: []const u8) ![]const u8 {
        const response = try s.request(path, body, false);
        if (response.status != 200 and response.status != 201) {
            std.debug.print("write {s} returned HTTP {d}\n", .{ path, response.status });
            return error.WriteFailed;
        }
        return response.body;
    }

    fn insertOne(s: *Server, path: []const u8, body: []const u8) !void {
        const bytes = try s.post(path, body);
        const ack = try std.json.parseFromSlice(struct { inserted: usize, failed: []const std.json.Value = &.{} }, a, bytes, .{ .ignore_unknown_fields = true });
        defer ack.deinit();
        if (ack.value.inserted != 1 or ack.value.failed.len != 0) return error.BatchNotAcknowledged;
    }

    const Frontier = struct { replay_applied_sequence: u64, replay_target_sequence: u64, rebuilding: bool };
    fn frontier(s: *Server, table: []const u8) !Frontier {
        const path = try std.mem.concat(a, u8, &.{ table, "/indexes/full_text_index_v0" });
        defer a.free(path);
        const result = try s.request(path, null, false);
        if (result.status != 200) return error.IndexStatusUnavailable;
        const parsed = try std.json.parseFromSlice(struct { status: Frontier }, a, result.body, .{ .ignore_unknown_fields = true });
        defer parsed.deinit();
        return parsed.value.status;
    }
};

fn checkQuery(bytes: []const u8, retained: bool) !void {
    const Response = struct {
        status: u16,
        @"error": ?std.json.Value = null,
        live_read: bool = false,
        remote_snapshot: ?[]const u8 = null,
    };
    const parsed = try std.json.parseFromSlice(struct { responses: []const Response }, a, bytes, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.responses.len != 1) return error.UnexpectedQueryResponse;
    const result = parsed.value.responses[0];
    if (result.status != 200 or result.@"error" != null) return error.QueryFailed;
    if (retained and (result.live_read or result.remote_snapshot == null or result.remote_snapshot.?.len == 0)) return error.ExpectedRetainedSnapshot;
}

const Writer = struct {
    gmail: bool,
    start: *std.Io.Event,
    failure: ?anyerror = null,

    fn run(w: *Writer) void {
        w.writeAll() catch |err| {
            w.failure = err;
        };
    }

    fn writeAll(w: *Writer) !void {
        var server = Server{};
        defer server.client.deinit();
        try w.start.wait(io);
        if (w.gmail) {
            const prefix = "source://job/gmail/records/";
            var retained: std.Io.Writer.Allocating = .init(a);
            defer retained.deinit();
            for (0..24) |batch| {
                var rows: std.Io.Writer.Allocating = .init(a);
                defer rows.deinit();
                var ids: std.Io.Writer.Allocating = .init(a);
                defer ids.deinit();
                for (0..9) |row| {
                    if (row != 0) {
                        try rows.writer.writeByte(',');
                        try ids.writer.writeByte(',');
                    }
                    const id = batch * 9 + row;
                    try rows.writer.print("\"{s}{d:0>3}\":{{\"doc_type\":\"source_item\",\"source_id\":\"gmail\",\"body\":\"{s}\"}}", .{ prefix, id, if (id == 0) "replayfinalsentinel" else "synthetic message" });
                    try ids.writer.print("\"{s}{d:0>3}\"", .{ prefix, id });
                }
                const query = try std.fmt.allocPrint(a, "{{\"query\":{{\"doc_id\":{{\"ids\":[{s}]}}}},\"order_by\":[{{\"field\":\"_id\"}}],\"fields\":[\"body\"],\"limit\":9}}", .{ids.written()});
                defer a.free(query);
                try checkQuery(try server.post("gmail_replay/query", query), false);
                const first_id = try std.fmt.allocPrint(a, "{s}{d:0>3}", .{ prefix, batch * 9 });
                defer a.free(first_id);
                const envelope = try std.fmt.allocPrint(a, "{{\"scoped_merge\":{{\"key_range\":{{\"from\":\"{s}\",\"to\":\"source://job/gmail/records0\"}},\"records\":{{{s}}},\"last_merged_id\":\"{s}\",\"delete_missing\":false,\"sync_level\":\"write\"}}}}", .{ prefix, rows.written(), first_id[0 .. first_id.len - 1] });
                defer a.free(envelope);
                const result = try server.request("gmail_replay/merge", envelope, false);
                if (result.status != 200) {
                    std.debug.print("scoped merge HTTP {d}: {s}\n", .{ result.status, result.body[0..@min(240, result.body.len)] });
                    return error.MergeFailed;
                }
                const ack = try std.json.parseFromSlice(struct { upserted: usize, failed: []const std.json.Value = &.{} }, a, result.body, .{ .ignore_unknown_fields = true });
                defer ack.deinit();
                if (ack.value.upserted != 9 or ack.value.failed.len != 0) return error.MergeNotAcknowledged;
                try checkQuery(try server.post("gmail_replay/query", query), false);
                if (batch != 0) try retained.writer.writeByte(',');
                try retained.writer.writeAll(ids.written());
            }
            // The hosted full-inventory writer finishes with a primary-range
            // reconciliation and an index visibility barrier for retained rows.
            const reconcile = try std.fmt.allocPrint(a, "{{\"scoped_merge\":{{\"key_range\":{{\"from\":\"{s}\",\"to\":\"source://job/gmail/records0\"}},\"records\":{{}},\"retain_ids\":[{s}],\"last_merged_id\":\"{s}\",\"delete_missing\":true,\"sync_level\":\"full_index\"}}}}", .{ prefix, retained.written(), prefix });
            defer a.free(reconcile);
            const response = try server.request("gmail_replay/merge", reconcile, false);
            if (response.status != 200) return error.ReconciliationFailed;
            const result = try std.json.parseFromSlice(struct { status: []const u8, skipped: usize, deleted: usize, upserted: usize }, a, response.body, .{ .ignore_unknown_fields = true });
            defer result.deinit();
            if (!std.mem.eql(u8, result.value.status, "success") or result.value.skipped != 216 or result.value.deleted != 0 or result.value.upserted != 0) return error.ReconciliationNotAcknowledged;
            return;
        }
        for (0..24) |batch| {
            const row = try std.fmt.allocPrint(a, "{{\"sync_level\":\"write\",\"inserts\":{{\"doc-{d}\":{{\"doc_type\":\"source_catalog\",\"source\":{{\"valid_until\":{d}}},\"body\":\"{s}\"}}}}}}", .{ batch % 4, 1000 + batch, if (batch == 20) "replayfinalsentinel" else "lease" });
            defer a.free(row);
            try server.insertOne("catalog_replay/batch", row);
        }
    }
};

fn exercise(s: *Server, catalog: *Writer, gmail: *Writer, start: *std.Io.Event, small_cut_budget: bool) !void {
    const catalog_thread = try std.Thread.spawn(.{}, Writer.run, .{catalog});
    defer catalog_thread.join();
    // Release an already-started writer even if creating the second one fails.
    errdefer start.set(io);
    const gmail_thread = try std.Thread.spawn(.{}, Writer.run, .{gmail});
    defer gmail_thread.join();
    start.set(io);
    var budget_rejections: usize = 0;
    var query_timeouts: usize = 0;
    var storage_refusals: usize = 0;
    for (0..12) |iteration| {
        // Source provisioning and existing-table discovery overlap catalog
        // queries and scoped imports in the hosted worker.
        if (iteration == 1) _ = try s.post("new_workspace_source", "{}");
        const metadata = try s.request("gmail_replay", null, false);
        if (metadata.status != 200) return error.SourceTableMetadataUnavailable;
        _ = try s.frontier("catalog_replay");
        const q = try s.request("catalog_replay/query",
            \\{"query":{"equals":"source_catalog","field":"doc_type"},"execution":{"value_verification":{"allow_scan":true,"max_documents":10000,"max_bytes":33554432,"max_regex_work":1000000}},"order_by":[{"field":"_id","desc":false}],"fields":["doc_type"],"limit":64}
        , true);
        if (q.status == 503 and std.mem.indexOf(u8, q.body, "index_rebuilding") != null) continue;
        if (small_cut_budget and q.status == 422 and std.mem.indexOf(u8, q.body, "query_candidate_budget_exceeded") != null) {
            budget_rejections += 1;
            continue;
        }
        if (small_cut_budget and q.status == 504 and std.mem.indexOf(u8, q.body, "query_timeout") != null) {
            query_timeouts += 1;
            continue;
        }
        if (small_cut_budget and q.status == 503 and std.mem.indexOf(u8, q.body, "storage_read_temporarily_unavailable") != null) {
            storage_refusals += 1;
            continue;
        }
        if (q.status != 200) {
            std.debug.print("catalog discovery during acquisition: HTTP {d}: {s}\n", .{ q.status, q.body[0..@min(300, q.body.len)] });
            return error.UnexpectedCatalogResponse;
        }
        try checkQuery(q.body, true);
    }
    if (small_cut_budget) {
        std.debug.print("catalog discovery: {d} cut-budget refusals, {d} query timeouts, {d} temporary storage refusals\n", .{ budget_rejections, query_timeouts, storage_refusals });
        if (budget_rejections == 0) return error.CutBudgetNotExercised;
    }
}

fn expectCaughtUp(s: *Server, table: []const u8, before: u64) !void {
    var status = try s.frontier(table);
    const acknowledged = status.replay_target_sequence;
    try std.testing.expect(acknowledged > before);
    var target = acknowledged;
    for (0..200) |_| {
        if (status.replay_applied_sequence >= target and !status.rebuilding) break;
        try io.sleep(.fromMilliseconds(50), .awake);
        status = try s.frontier(table);
        target = @max(target, status.replay_target_sequence);
    }
    if (status.replay_applied_sequence < target or status.rebuilding) {
        std.debug.print("{s} replay stalled after writes stopped: applied={d} target={d} acknowledged={d}\n", .{ table, status.replay_applied_sequence, status.replay_target_sequence, acknowledged });
        const search_path = try std.mem.concat(a, u8, &.{ table, "/query" });
        defer a.free(search_path);
        for (0..3) |_| {
            const q = try s.request(search_path, "{\"query\":{\"match\":\"replayfinalsentinel\",\"field\":\"body\"},\"limit\":2}", true);
            if (q.status != 503 or std.mem.indexOf(u8, q.body, "index_rebuilding") == null) return error.StallWithoutRebuildingSearchError;
            try io.sleep(.fromMilliseconds(250), .awake);
            const check = try s.frontier(table);
            if (check.replay_applied_sequence != status.replay_applied_sequence or check.replay_target_sequence != status.replay_target_sequence) return error.FrontierStillMoving;
        }
        return error.ReplayStalledWithPersistent503;
    }
    const path = try std.mem.concat(a, u8, &.{ table, "/query" });
    defer a.free(path);
    const result = try s.request(path,
        \\{"query":{"match":"replayfinalsentinel","field":"body"},"limit":2,"fields":["_id"]}
    , false);
    try std.testing.expectEqual(@as(u16, 200), result.status);
    const Hit = struct { _id: []const u8 };
    const parsed = try std.json.parseFromSlice(struct { responses: []const struct { status: u16, hits: struct { hits: []const Hit } } }, a, result.body, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 1), parsed.value.responses.len);
    const response = parsed.value.responses[0];
    try std.testing.expectEqual(@as(u16, 200), response.status);
    try std.testing.expectEqual(@as(usize, 1), response.hits.hits.len);
    try std.testing.expectEqualStrings(if (std.mem.eql(u8, table, "gmail_replay")) "source://job/gmail/records/000" else "doc-0", response.hits.hits[0]._id);
}

test "Lite full-text replay catches up after concurrent catalog and content writes" {
    const binary = std.testing.environ.getPosix("ANTFLY_LITE_TEST_BINARY") orelse return error.SkipZigTest;
    if (!std.fs.path.isAbsolute(binary)) return error.ExpectedAbsoluteBinary;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var server = Server{};
    defer server.client.deinit();
    // Reject an occupied port before sending fixture data to a server.
    if (server.request("", null, false)) |_| return error.PortAlreadyInUse else |_| {}
    const small_cut_budget = std.mem.eql(u8, std.testing.environ.getPosix("ANTFLY_LITE_TEST_SMALL_CUT_BUDGET") orelse "", "1");
    // Exercise the same retained-cut boundary as a full hosted repository
    // with two slots and ordinary catalog reads. Short expiry keeps the
    // subsequent stalled-search check independent of a retained quota error.
    const config = if (small_cut_budget) "{\"lake_indexes\":{\"query_cursors\":{\"max_native_cuts\":2,\"retention_ms\":2000}}}" else "{}";
    try tmp.dir.writeFile(io, .{ .sub_path = "config.json", .data = config });
    var child = try std.process.spawn(io, .{ .argv = &.{ binary, "standalone", "--config", "config.json", "--host", "127.0.0.1", "--port", "18425", "--health", "false", "--data-dir", "runtime", "--storage-engine", "lite", "--storage-path", "replay.aflite" }, .cwd = .{ .dir = tmp.dir }, .stdin = .ignore, .stdout = .ignore, .stderr = .ignore });
    defer child.kill(io);
    // Allow a cold debug binary to finish platform validation and startup.
    for (0..600) |_| {
        if (server.request("", null, false)) |r| {
            if (r.status == 200) break;
        } else |_| {}
        try io.sleep(.fromMilliseconds(50), .awake);
    } else return error.ServerStartupTimedOut;
    _ = try server.post("catalog_replay", "{}");
    _ = try server.post("gmail_replay", "{}");
    try server.insertOne("catalog_replay/batch", "{\"sync_level\":\"full_index\",\"inserts\":{\"doc-0\":{\"doc_type\":\"source_catalog\",\"body\":\"initial\"}}}");
    const catalog_start = try server.frontier("catalog_replay");
    const gmail_start = try server.frontier("gmail_replay");
    var start: std.Io.Event = .unset;
    var catalog = Writer{ .gmail = false, .start = &start };
    var gmail = Writer{ .gmail = true, .start = &start };
    const discovery_result = exercise(&server, &catalog, &gmail, &start, small_cut_budget);
    if (catalog.failure) |err| return err;
    if (gmail.failure) |err| return err;
    try expectCaughtUp(&server, "catalog_replay", catalog_start.replay_target_sequence);
    try expectCaughtUp(&server, "gmail_replay", gmail_start.replay_target_sequence);
    // Classify replay after acknowledged writes even if discovery returned an unexpected response.
    try discovery_result;
    // Native admission keeps expired cuts for a 30s grace period beyond
    // the 2s cursor lifetime. Only a known quota refusal can be retried.
    const started = std.Io.Clock.awake.now(io);
    const discovery = while (true) {
        const response = try server.request("catalog_replay/query",
            \\{"query":{"equals":"source_catalog","field":"doc_type"},"execution":{"value_verification":{"allow_scan":true,"max_documents":10000,"max_bytes":33554432,"max_regex_work":1000000}},"order_by":[{"field":"_id","desc":false}],"fields":["version","doc_type","source","document_version","published_revision"],"limit":64}
        , true);
        if (!small_cut_budget or response.status != 422 or
            std.mem.indexOf(u8, response.body, "query_candidate_budget_exceeded") == null or
            started.durationTo(std.Io.Clock.awake.now(io)).toSeconds() >= 40) break response;
        try io.sleep(.fromMilliseconds(1000), .awake);
    };
    if (discovery.status != 200) std.debug.print("final discovery HTTP {d}: {s}\n", .{ discovery.status, discovery.body[0..@min(300, discovery.body.len)] });
    try std.testing.expectEqual(@as(u16, 200), discovery.status);
    try checkQuery(discovery.body, true);
    const Page = struct { responses: []const struct { hits: struct { hits: []const struct { _id: []const u8 } } } };
    const page = try std.json.parseFromSlice(Page, a, discovery.body, .{ .ignore_unknown_fields = true });
    defer page.deinit();
    const hits = page.value.responses[0].hits.hits;
    try std.testing.expectEqual(@as(usize, 4), hits.len);
    for (hits, [_][]const u8{ "doc-0", "doc-1", "doc-2", "doc-3" }) |hit, id| try std.testing.expectEqualStrings(id, hit._id);
}
