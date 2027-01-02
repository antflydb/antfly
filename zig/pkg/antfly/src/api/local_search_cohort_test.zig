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

test {
    _ = @import("../data/periodic_dispatch.zig");
    _ = @import("../data/statement_recovery.zig");
}
const db_mod = @import("antfly_source_root").antfly_sources.selected_db;
const TestDirectory = @import("antfly_local_sources").common_test_directory.TestDirectory;
const query_api = @import("antfly_local_sources").api_query;
const sc = @import("search_cohort.zig");
const Group = @import("local_search_cohort.zig").Group(db_mod.DB, db_mod.types.SearchRequest);

fn statsCancellation() !void {
    const src = @import("antfly_local_sources");
    const stats = src.search_distributed_stats;
    const Stop = struct {
        remaining: usize,
        fn check(ptr: *const anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(@constCast(ptr)));
            if (self.remaining == 0) return true;
            self.remaining -= 1;
            return false;
        }
    };
    var terms: [65]stats.TermDocFreq = undefined;
    @memset(&terms, .{ .term = "one", .doc_freq = 1 });
    const rows = [_]stats.TextFieldStats{.{ .field = "body", .term_doc_freqs = &terms }};
    const a = std.testing.allocator;
    for (0..32) |i| {
        var stop = Stop{ .remaining = i };
        const req = db_mod.types.SearchRequest{ .cancellation = .{ .ptr = &stop, .is_cancelled_fn = Stop.check } };
        const out = src.api_local_query_contract.mergeDistributedTextStatsForRequest(a, &.{&rows}, &req) catch |err| {
            if (err == error.Cancelled) continue;
            return err;
        };
        defer stats.deinitTextFieldStats(a, out);
        try std.testing.expect(i >= 6);
        try std.testing.expectEqual(65, out[0].term_doc_freqs[0].doc_freq);
        return;
    }
    return error.UnexpectedCancellation;
}

fn statsAllocationFailure(a: std.mem.Allocator) !void {
    const src = @import("antfly_local_sources");
    const stats = src.search_distributed_stats;
    var field = "body".*;
    var term = "first".*;
    const rows = [_]stats.TextFieldStats{
        .{ .field = &field, .global_doc_count = 2, .term_doc_freqs = &.{.{ .term = &term, .doc_freq = 1 }} },
        .{ .field = "title", .global_doc_count = 1, .term_doc_freqs = &.{.{ .term = "other", .doc_freq = 1 }} },
    };
    const merged = try src.api_local_query_contract.mergeDistributedTextStats(a, &.{ &rows, &rows });
    defer stats.deinitTextFieldStats(a, merged);
    field[0] = 'x';
    term[0] = 'x';
    try std.testing.expectEqual(2, merged.len);
    for (merged) |item| {
        if (!std.mem.eql(u8, item.field, "body")) continue;
        try std.testing.expectEqual(4, item.global_doc_count);
        try std.testing.expectEqualStrings("first", item.term_doc_freqs[0].term);
        try std.testing.expectEqual(2, item.term_doc_freqs[0].doc_freq);
        return;
    }
    return error.MissingStats;
}

fn namedRelationWindows() !void {
    const a = std.testing.allocator;
    const routes = @import("table_reads.zig");
    for ([_][]const u8{
        \\{"retrievers":{"text":{"text":{"query":{"match":{"field":"body","text":"needle"}}}}},"fields":["key"],"offset":1,"limit":2,"aggregations":{"list":{"type":"terms","field":"key","from":"$retrievers.text"},"page":{"type":"terms","field":"key","from":"$hits"}}}
        ,
        \\{"retrievers":{"a":{"semantic":{"index":"va","vector":[1.0,0.0,0.0]}},"b":{"semantic":{"index":"vb","vector":[0.0,1.0,0.0]}}},"fusion":{"method":"rrf"},"offset":0,"limit":2,"fields":["key"],"aggregations":{"list":{"type":"terms","field":"key","from":"$retrievers.a"},"page":{"type":"terms","field":"key","from":"$hits"}}}
        ,
    }) |body| {
        var parsed = try query_api.parsePublicQueryRequest(a, null, "docs", body);
        defer parsed.deinit(a);
        const window = try routes.rankedShardRequest(a, parsed.req) orelse return error.MissingStatementWindow;
        try std.testing.expect(window.include_all_fields and window.include_stored);
        try std.testing.expect(window.offset == 0 and window.limit == parsed.req.limit + parsed.req.offset);
        try std.testing.expect(window.relation_aggregations_json.len == 0 and window.captured_relations.len == 0);
        try std.testing.expect(parsed.req.captured_relations.len != 0);
    }
}

test "retained read client search cohort exact reduction pins full and final partial hydration pages" {
    const a = std.testing.allocator;
    const routes = @import("table_reads.zig");
    var path = try TestDirectory.init("statement-pages");
    defer path.cleanup();
    var db = try db_mod.DB.open(a, path.path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 }, .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    var keys: [129][8]u8 = undefined;
    var writes: [129]db_mod.types.BatchWrite = undefined;
    for (&writes, &keys, 0..) |*write, *key, i| {
        write.* = .{ .key = try std.fmt.bufPrint(key, "a{d:0>3}", .{i}), .value = if (i == 128) "{\"n\":3}" else "{\"n\":1}" };
    }
    try db.batch(.{ .writes = &writes, .sync_level = .full_index });
    var request = db_mod.types.SearchRequest{ .limit = 0, .count_only = true };
    request.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    const shard = try routes.rankedShardRequest(a, request) orelse return error.ExpectedPrimaryReduction;
    var group = Group{ .db = &db, .request = &shard, .group_id = 21, .table_id = 7, .topology_epoch = 5 };
    var pins = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{group.participant()}, &.{21}, .{ .table_id = 7, .topology_epoch = 5 });
    defer pins.deinit();
    try db.batch(.{ .deletes = &.{ "a000", "a064", "a128" }, .sync_level = .full_index });
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(a);
    var result = try routes.executeRankedCohort(a, &.{21}, request, &pins, &meta);
    defer result.deinit();
    try std.testing.expectEqual(129, result.total_hits);
    try std.testing.expectEqualStrings("131", meta.aggregation_results[0].value_json.?);
}

test "retained read client search cohort successor preserves the parent clock on a new local receipt" {
    const native = @import("antfly_local_sources").storage_statement_read_fence;
    const visibility = native.test_receipts.visibility;
    const T = native.timeline.Time;
    var path = try TestDirectory.init("statement-successor");
    defer path.cleanup();
    var db = try db_mod.DB.open(std.testing.allocator, path.path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = 22, .range_id = 22 }, .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    const imports = @import("antfly_local_sources");
    const ordered = @import("../data/statement_entry.zig");
    const realm: [32]u8 = @splat('b');
    const timeline = try imports.common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 3);
    const fence = imports.metadata_catalog_route_contract.CatalogRouteFence{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 10,
        .table_id = 7,
        .topology_epoch = 7,
        .statement_timeline = timeline,
        .route = .{ .group_id = 21, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
    };
    const target = ordered.Target{ .table = "docs", .fence = &fence, .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } } };
    const owner = visibility.Owner{ .incarnation = db.statementBinding().domain().?, .lineage = timeline.lineage };
    const entry = visibility.Entry{ .owner = owner, .term = 2, .index = 8, .predecessor = 0 };

    try db.updateRange(.{ .start = "m", .end = "" });
    const bounds = native.RankedRead.rangeDigest("m", "");
    const receiver = visibility.Receiver{ .split_destination = .{
        .marker = .{ .transition_id = 4, .attempt_epoch = 2, .source_group_id = 21, .destination_group_id = 22, .bootstrap_complete = true },
        .sequence = 19,
    } };
    var source_path = try TestDirectory.init("statement-source-seal");
    defer source_path.cleanup();
    const options = db_mod.OpenOptions{ .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 }, .start_optional_runtimes = false, .start_index_workers = false };
    const original = native.RankedRead.rangeDigest("", "");
    const seal = visibility.SourceSeal{ .plan = @splat(12), .bounds = original, .copy = try visibility.SourceSeal.splitCopy(bounds, receiver.split_destination) };
    var parent: visibility.Progress = undefined;
    {
        var source = try db_mod.DB.open(std.testing.allocator, source_path.path(), options);
        defer source.close();
        const prior = visibility.Owner{ .lineage = owner.lineage, .incarnation = source.statementBinding().domain().? };
        const initial = try source.applyOrderedTimelineBaseline(.{ .owner = prior, .term = 8, .index = 97, .predecessor = 0 }, T.tick(14), original);
        try std.testing.expectError(error.InvalidTimelineOwner, db.applyOrderedTimelineSuccessor(entry, bounds, &.{initial.progress}, receiver));
        const command = ordered.SealCommand{
            .action = .freeze,
            .predecessor = initial.progress.position,
            .prior_cut = @splat(9),
            .seal = seal,
            .split = .{ .transition_id = 4, .attempt_epoch = 2, .destination_group_id = 22, .delta_sequence = 19, .destination_bounds = bounds },
        };
        var stale = command;
        stale.predecessor.term -= 1;
        const stale_bytes = try stale.encode(std.testing.allocator, target);
        defer std.testing.allocator.free(stale_bytes);
        try std.testing.expectError(error.InvalidTimelinePosition, ordered.apply(std.testing.allocator, &source, target, .{ .term = 9, .index = 100 }, stale_bytes, false));
        const encoded = try command.encode(std.testing.allocator, target);
        defer std.testing.allocator.free(encoded);
        try std.testing.expect(ordered.looksLikeEntry(encoded));
        try ordered.apply(std.testing.allocator, &source, target, .{ .term = 9, .index = 100 }, encoded, false);
        parent = try source.captureOrderedTimelineParent(prior, original);
        try std.testing.expectEqual(initial.progress.last, parent.last);
        try std.testing.expectEqual(initial.progress.closed, parent.closed);
    }
    {
        var source = try db_mod.DB.open(std.testing.allocator, source_path.path(), options);
        defer source.close();
        const freeze = visibility.Entry{ .owner = parent.owner, .term = 9, .index = 100, .predecessor = 97 };
        const recovered = try source.captureOrderedTimelineParent(parent.owner, original);
        try std.testing.expectEqualDeep(parent, recovered);
        try std.testing.expectEqualDeep(parent, (try source.applyOrderedTimelineSeal(freeze, 8, .freeze, seal)).progress);
        try std.testing.expectError(error.InvalidTimelinePosition, source.applyOrderedTimelineSeal(freeze, 7, .freeze, seal));
        try std.testing.expect(recovered.idleClose(30) == null);
        try std.testing.expectError(error.TimelineSealed, recovered.propose(30, T.tick(1)));
        try std.testing.expectError(error.TimelineSealed, source.applyOrderedTimelineClose(.{ .term = 10, .index = 101 }, parent.owner, T.tick(18)));
        var foreign = seal;
        foreign.plan = @splat(13);
        try std.testing.expectError(error.InvalidTimelinePosition, source.applyOrderedTimelineSeal(freeze, 8, .freeze, foreign));
        const release = visibility.Entry{ .owner = parent.owner, .term = 10, .index = 102, .predecessor = 100 };
        try std.testing.expectError(error.InvalidTimelineOwner, source.applyOrderedTimelineSeal(release, 9, .release, foreign));
        const resumed = try source.applyOrderedTimelineSeal(release, 9, .release, seal);
        try std.testing.expectEqualDeep(resumed, try source.applyOrderedTimelineSeal(release, 9, .release, seal));
        try std.testing.expectEqualDeep(resumed, try source.applyOrderedTimelineSeal(freeze, 8, .freeze, seal));
        var future = freeze;
        future.term = 11;
        try std.testing.expectError(error.InvalidTimelinePosition, source.applyOrderedTimelineSeal(future, 8, .freeze, seal));
        try std.testing.expect(resumed.progress.seal == null);
        try source.applyOrderedTimelineClose(.{ .term = 10, .index = 103 }, parent.owner, T.tick(18));
    }
    try std.testing.expectError(error.SplitBootstrapIncomplete, db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    var wrong = receiver;
    wrong.split_destination.marker.attempt_epoch += 1;
    try db.setSplitBootstrapMarker(wrong.split_destination.marker);
    try db.setSplitDeltaFinalSeq(18);
    try std.testing.expectError(error.ConflictingSplitTransition, db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    try db.setSplitBootstrapMarker(receiver.split_destination.marker);
    try std.testing.expectError(error.StaleSplitBootstrap, db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    try db.setSplitDeltaFinalSeq(19);
    try std.testing.expectError(error.InvalidTimelineOwner, db.applyOrderedTimelineSuccessor(entry, native.RankedRead.rangeDigest("a", "b"), &.{parent}, receiver));
    const installed = try db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver);
    try std.testing.expectError(error.InvalidTimelineOwner, db.captureOrderedTimelineParent(owner, native.RankedRead.rangeDigest("a", "b")));
    try std.testing.expectEqualDeep(installed.progress, try db.captureOrderedTimelineParent(owner, bounds));
    try std.testing.expectError(error.InvalidTimelineBaseline, db.verifyOrderedTimelineBaseline(entry, T.tick(14), bounds));
    try std.testing.expectEqualDeep(installed, try db.verifyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    try std.testing.expectEqualDeep(installed, try db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    try db.clearSplitBootstrapMarker();
    try std.testing.expectError(error.InvalidTimelineBaseline, db.verifyOrderedTimelineSuccessor(entry, bounds, &.{parent}, wrong));
    wrong = receiver;
    wrong.split_destination.sequence += 1;
    try std.testing.expectError(error.InvalidTimelineBaseline, db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, wrong));
    var other = parent;
    other.position.index += 1;
    try std.testing.expectError(error.InvalidTimelineBaseline, db.applyOrderedTimelineSuccessor(entry, bounds, &.{other}, receiver));
    try std.testing.expectError(error.InvalidTimelineBaseline, db.verifyOrderedTimelineSuccessor(entry, bounds, &.{other}, receiver));
    other.owner.incarnation = @splat(8);
    try std.testing.expectError(error.InvalidTimelineOwner, db.applyOrderedTimelineSuccessor(entry, bounds, &.{ parent, other }, receiver));
    try std.testing.expectError(error.InvalidTimelineBaseline, db.applyOrderedTimelineBaseline(entry, T.tick(14), bounds));
    try std.testing.expectEqualDeep(installed, try db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
    try db.applyOrderedTimelineClose(.{ .term = 2, .index = 9 }, owner, T.tick(18));
    try std.testing.expectError(error.InvalidTimelineBaseline, db.applyOrderedTimelineSuccessor(entry, bounds, &.{parent}, receiver));
}

test "retained read client search cohort resolves prepared documents and visibility in one database mutation" {
    const imports = @import("antfly_local_sources");
    const tx = imports.storage_transactions;
    const receipts = imports.storage_statement_read_fence.test_receipts;
    const T = imports.storage_statement_read_fence.timeline.Time;
    const a = std.testing.allocator;
    var path = try TestDirectory.init("statement-phase-two");
    defer path.cleanup();
    const options = db_mod.OpenOptions{ .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 }, .start_optional_runtimes = false, .start_index_workers = false };
    const id: tx.TxnId = @splat(11);
    const value = "{\"n\":17}";
    const lineage: [16]u8 = @splat(2);
    {
        var db = try db_mod.DB.open(a, path.path(), options);
        defer db.close();
        const domain = db.statementBinding().domain() orelse return error.InvalidTimelineOwner;
        const owner = receipts.visibility.Owner{ .incarnation = domain, .lineage = lineage };
        _ = try db.applyOrderedTimelineBaseline(.{ .owner = owner, .term = 1, .index = 1, .predecessor = 0 }, T.tick(1), imports.storage_statement_read_fence.RankedRead.rangeDigest("", ""));
        var manager = try tx.TxnManager.init(a, db.core.store);
        defer manager.deinit();
        try manager.initTransaction(id, 100);
        const vote: tx.TimelinePrepare = .{
            .entry = .{ .owner = owner, .term = 1, .index = 2, .predecessor = 1 },
            .assignment = .{ .physical = 2, .dependency = T.tick(1), .proposed = T.tick(3) },
        };
        var wrong = vote;
        wrong.entry.owner.incarnation[0] ^= 1;
        try std.testing.expectError(error.InvalidTimelineOwner, db.prepareTimelineVote(id, &.{.{ .key = "b", .value = value }}, &.{}, wrong));
        try std.testing.expect(!try manager.hasIntents(id));
        for (0..2) |_| try db.prepareTimelineVote(id, &.{.{ .key = "b", .value = value }}, &.{}, vote);
        try std.testing.expect(try manager.hasIntents(id));
        try db.applyOrderedTimelineClose(.{ .term = 1, .index = 3 }, owner, T.tick(9));
        var decision: tx.TimelineDecision = .{
            .entry = .{ .owner = owner, .term = 2, .index = 4, .predecessor = 3 },
            .commit = T.tick(5),
        };
        decision.entry.owner.incarnation[0] ^= 1;
        try std.testing.expectError(error.InvalidTimelineOwner, db.resolveTimelineDecision(id, 200, decision));
        try std.testing.expect(try manager.hasIntents(id));
        decision.entry.owner = owner;
        try db.resolveTimelineDecision(id, 200, decision);
        try db.prepareTimelineVote(id, &.{.{ .key = "b", .value = value }}, &.{}, vote);
        try std.testing.expect(!try manager.hasIntents(id));
        decision.entry.term += 1;
        try std.testing.expectError(error.ConflictingOrderedApplyReceipt, db.resolveTimelineDecision(id, 200, decision));
        decision.entry.term -= 1;
        try std.testing.expectError(error.InvalidTimelineDecision, db.resolveTimelineDecision(id, 201, decision));
        decision.commit = T.tick(6);
        try std.testing.expectError(error.InvalidTimelineDecision, db.resolveTimelineDecision(id, 200, decision));
        decision.commit = T.tick(5);
        try db.resolveTimelineDecision(id, 200, decision);
        try std.testing.expect(!try manager.hasIntents(id));
        const other: tx.TxnId = @splat(12);
        try manager.initTransaction(other, 201);
        const abort: tx.TimelineDecision = .{
            .entry = .{ .owner = owner, .term = 2, .index = 5, .predecessor = 4 },
            .commit = null,
        };
        try db.resolveTimelineDecision(other, 202, abort);
        try db.resolveTimelineDecision(other, 202, abort);
        try db.resolveTimelineDecision(id, 200, decision);
    }
    var reopened = try db_mod.DB.open(a, path.path(), options);
    defer reopened.close();
    const row = try reopened.get(a, "b") orelse return error.MissingProjection;
    defer a.free(row);
    try std.testing.expectEqualStrings(value, row);
    const state = try reopened.probeTimeline(lineage) orelse return error.MissingTimelineBaseline;
    try std.testing.expectEqual(5, state.progress.position.index);
    try std.testing.expectEqual(T.tick(9), state.progress.closed);
    var read = try reopened.core.store.beginReadTxn();
    defer read.abort();
    const decision = try receipts.visibility.outcome(&read, id) orelse return error.MissingTimelineDecision;
    try std.testing.expectEqual(T.tick(5), decision.commit.?);
}

test "retained read client search cohort distinguishes transaction debt from primary and replay contention" {
    const a = std.testing.allocator;
    var path = try TestDirectory.init("statement-fence-debt");
    defer path.cleanup();
    var db = try db_mod.DB.open(a, path.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    const primary = db.core.snapshot_admission;
    const replay = db.core.snapshot_replay_admission;
    {
        var writer = primary.tryAcquireMutation() orelse return error.UnexpectedContention;
        defer writer.release();
        try std.testing.expect((try db.tryStatementReadFence()) == null);
    }
    {
        var writer = replay.tryAcquireMutation() orelse return error.UnexpectedContention;
        defer writer.release();
        try std.testing.expect((try db.tryStatementReadFence()) == null);
        var available = primary.tryAcquireMutation() orelse return error.LeakedFence;
        available.release();
    }
    const id: @import("antfly_local_sources").storage_transactions.TxnId = @splat(33);
    _ = try db.beginTransactionWithId(id, 10);
    try db.writeIntents(id, &.{.{ .key = "b", .value = "{\"id\":2}" }}, &.{});
    try std.testing.expect((try db.tryStatementReadFence()) == null);
    inline for (.{ primary, replay }) |gate| {
        var available = gate.tryAcquireMutation() orelse return error.LeakedFence;
        available.release();
    }
    try db.commitTransaction(id, 11);
    var capture = (try db.tryStatementReadFence()) orelse return error.UnexpectedContention;
    defer capture.release();
    inline for (.{ .primary, .replay, .transaction }) |reason|
        try std.testing.expectEqual(@as(u64, 1), primary.conflictCount(reason));
}

test "retained read client search cohort retains protected storage only with a captured ranked snapshot" {
    const t = std.testing;
    const a = t.allocator;
    const Protection = @import("antfly_local_sources").storage_lsm_backend_mod.WalProtection;
    var dir = try TestDirectory.init("protected-ranked-frontier");
    defer dir.cleanup();
    var protection = Protection.initForDirectory(t.io, &@splat(41), @splat(12));
    defer protection.deinit();
    var db = try db_mod.DB.open(a, dir.path(), .{
        .primary_backend = .{ .lsm = .{ .wal_protection = &protection } },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try db.setSchemaJson(a,
        \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
    );
    try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
    const retained = db.core.primary_store_owner.lsmBackend().?.statementReadStats().?.readers;
    {
        const empty_req = db_mod.types.SearchRequest{
            .index_name = "text",
            .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
            .limit = 2,
        };
        var empty_reader = blk: {
            var empty_fence = (try db.tryRankedStatementReadFence()) orelse return error.Backpressured;
            defer empty_fence.release();
            try t.expectEqual(0, retained.load(.acquire));
            break :blk try db.captureRankedStatementAtFence(a, empty_req, &empty_fence);
        };
        defer empty_reader.deinit();
        try t.expectEqual(1, retained.load(.acquire));
        const empty_stats = try empty_reader.componentStats(a, 0);
        defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(a, empty_stats);
    }
    try t.expectEqual(0, retained.load(.acquire));
}

test "retained read client search cohort ranked captures share exclusion until the last release" {
    var path = try TestDirectory.init("ranked-shared-capture");
    defer path.cleanup();
    var db = try db_mod.DB.open(std.testing.allocator, path.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    const primary = db.core.snapshot_admission;
    const replay = db.core.snapshot_replay_admission;
    for ([_]bool{ false, true }) |leader_first| {
        const misses = primary.conflictCount(.primary);
        var first = (try db.tryRankedStatementReadFence()) orelse return error.UnexpectedContention;
        defer first.release();
        var second = (try db.tryRankedStatementReadFence()) orelse return error.UnexpectedContention;
        defer second.release();
        try std.testing.expectEqual(misses, primary.conflictCount(.primary));
        const target = try db.statementFenceSequence(&first);
        try std.testing.expectEqual(target, try db.statementFenceSequence(&second));
        try std.testing.expect((try db.tryStatementReadFence()) == null);
        try std.testing.expect((try db.tryEmbeddedBackupReadFence()) == null);
        if (comptime @hasField(db_mod.DB.StatementReadFence, "primary")) {
            for ([_]*db_mod.DB.StatementReadFence{ &first, &second }) |held| {
                try std.testing.expectError(error.InvalidArgument, db.captureRelationalStatementSnapshotAtFence(held));
                try std.testing.expectError(error.InvalidArgument, held.primary.borrowMutation());
                try std.testing.expectError(error.InvalidArgument, held.replay.borrowMutation());
            }
        }
        const retired = if (leader_first) &first else &second;
        const retained = if (leader_first) &second else &first;
        retired.release();
        retired.release();
        if (comptime @hasField(db_mod.DB.StatementReadFence, "primary"))
            try std.testing.expectError(error.SqlStatementSnapshotRequired, db.statementFenceSequence(retired));
        try std.testing.expectEqual(target, try db.statementFenceSequence(retained));
        try std.testing.expect((try db.tryRankedStatementReadFence()) == null);
        try std.testing.expect(primary.tryAcquireMutation() == null);
        try std.testing.expect(replay.tryAcquireMutation() == null);
        retained.release();
        inline for (.{ primary, replay }) |gate| {
            var writer = gate.tryAcquireMutation() orelse return error.LeakedFence;
            writer.release();
        }
    }
    var ordinary = (try db.tryStatementReadFence()) orelse return error.LeakedFence;
    defer ordinary.release();
    try std.testing.expect((try db.tryRankedStatementReadFence()) == null);
}

test "retained read client search cohort ranked captures bound each group and validate debt on join" {
    if (comptime !@hasField(db_mod.DB.StatementReadFence, "primary")) return error.SkipZigTest;
    var path = try TestDirectory.init("ranked-capture-debt");
    defer path.cleanup();
    var db = try db_mod.DB.open(std.testing.allocator, path.path(), .{ .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    const primary = db.core.snapshot_admission;
    const replay = db.core.snapshot_replay_admission;
    {
        var refs: [@TypeOf(primary.ranked).limit]db_mod.DB.StatementReadFence = undefined;
        var held: usize = 0;
        defer for (refs[0..held]) |*fence| fence.release();
        for (&refs) |*fence| {
            fence.* = (try db.tryRankedStatementReadFence()) orelse return error.UnexpectedContention;
            held += 1;
        }
        try std.testing.expect((try db.tryRankedStatementReadFence()) == null);
    }
    const id: @import("antfly_local_sources").storage_transactions.TxnId = @splat(34);
    _ = try db.beginTransactionWithId(id, 10);
    try db.writeIntents(id, &.{.{ .key = "b", .value = "{}" }}, &.{});
    {
        // Model the first caller after publishing exclusion and before
        // checking its debt. A joining caller must still check for itself.
        var pending = db_mod.DB.StatementReadFence{
            .owner = &db,
            .primary = primary.tryAcquireCapture().?,
            .replay = replay.tryAcquireLogicalCapture().?,
        };
        pending.shareRanked();
        defer pending.release();
        try std.testing.expect((try db.tryRankedStatementReadFence()) == null);
        try std.testing.expectEqual(@as(u64, 1), primary.conflictCount(.transaction));
        try std.testing.expect(primary.tryAcquireMutation() == null);
        try std.testing.expect(replay.tryAcquireMutation() == null);
    }
    inline for (.{ primary, replay }) |gate| {
        var writer = gate.tryAcquireMutation() orelse return error.LeakedFence;
        writer.release();
    }
    try db.commitTransaction(id, 11);
    var ready = (try db.tryRankedStatementReadFence()) orelse return error.LeakedFence;
    defer ready.release();
}

test "retained read client search cohort intersects native primary pins after coordinator loss" {
    const a = std.testing.allocator;
    const native = @import("antfly_local_sources").storage_statement_read_fence;
    const receipts = native.test_receipts;
    const T = native.timeline.Time;
    const imports = @import("antfly_local_sources");
    const Stamp = @import("../data/statement_close.zig").Stamp;
    const realm: [32]u8 = @splat('a');
    const timeline = try imports.common_topology_records.TableRecord.StatementTimeline.derive(realm, 7, 2);
    const left_route: imports.metadata_catalog_route_contract.CatalogRouteFence = .{
        .metadata_group_id = 1,
        .metadata_incarnation = realm,
        .catalog_revision = 8,
        .table_id = 7,
        .topology_epoch = 5,
        .statement_timeline = timeline,
        .route = .{ .group_id = 21, .range_id = 21, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } },
    };
    var right_route = left_route;
    right_route.route = .{ .group_id = 34, .range_id = 34, .identity_namespace = .{ .table_id = 7, .shard_id = 34, .range_id = 34 } };
    var l_path = try TestDirectory.init("cold-left");
    defer l_path.cleanup();
    var r_path = try TestDirectory.init("cold-right");
    defer r_path.cleanup();
    var left = try db_mod.DB.open(a, l_path.path(), .{ .online_source_authority = .raft, .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 }, .start_optional_runtimes = false, .start_index_workers = false });
    defer left.close();
    var right = try db_mod.DB.open(a, r_path.path(), .{ .online_source_authority = .raft, .identity_namespace = .{ .table_id = 7, .shard_id = 34, .range_id = 34 }, .start_optional_runtimes = false, .start_index_workers = false });
    defer right.close();
    var request = db_mod.types.SearchRequest{};
    request.limit = 0;
    request.count_only = true;
    request.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    const shard = try @import("table_reads.zig").rankedShardRequest(a, request) orelse return error.ExpectedPrimaryReduction;
    var l = Group{ .db = &left, .request = &shard, .group_id = 21, .table_id = 7, .topology_epoch = 5 };
    var r = Group{ .db = &right, .request = &shard, .group_id = 34, .table_id = 7, .topology_epoch = 5 };
    const parts = [_]sc.Participant(db_mod.DB.RankedStatement){ l.participant(), r.participant() };
    var opts = sc.Options{ .table_id = 7, .topology_epoch = 5 };
    const ids = [_]u64{ 21, 34 };
    var domains: [2][16]u8 = undefined;
    {
        var legacy = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts);
        defer legacy.deinit();
        try std.testing.expect(legacy.read_time == null);
        for (legacy.readers, 0..) |reader, i| domains[i] = reader.proof.sequence_domain orelse return error.MissingDomain;
    }
    opts.required_lineage = timeline.lineage;
    try std.testing.expectError(error.CatalogGenerationChanged, sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts));
    try std.testing.expectError(error.MissingTimelineBaseline, receipts.visibility.TimelineProbe.require(&left, timeline.lineage));
    // Two independent primary checkpoints share a store signing key.
    // Migrate at one instant despite different physical receipt positions.
    const migration = @import("../metadata/storage/statement_activation.zig");
    var store_path = try TestDirectory.init("cold-signing-root");
    defer store_path.cleanup();
    var signer = migration.StatementSigner{
        .root = try imports.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, store_path.path()),
        .pq = try imports.storage_db_root_signing_identity.preparePqIdentity(a, std.testing.io, store_path.path()),
    };
    defer signer.deinit();
    var owners: [2]migration.Range = undefined;
    for (&owners, ids, 0..) |*route, id, i| route.* = .{
        .group = id,
        .shard = id,
        .range = id,
        .bounds = native.RankedRead.rangeDigest(if (i == 0) "" else "m", if (i == 0) "m" else ""),
        .primary_root = if (i == 0) left.root_incarnation else right.root_incarnation,
        .placement = .{ .node = 1, .store = 2, .replica = id, .version = 1, .root = signer.root.root_incarnation },
    };
    const intent = migration.Intent{
        .metadata_group = 1,
        .table = 7,
        .incarnation = realm,
        .generation = 1,
        .definition = @splat(7),
        .baseline = 4,
        .ranges = &owners,
    };
    try left.updateRange(.{ .start = "", .end = "m" });
    try right.updateRange(.{ .start = "m", .end = "" });
    const digest = try intent.digest(a);
    // A new leader can resume the same committed cut on its own primary.
    // Until placement CAS succeeds it cannot acknowledge the old plan.
    {
        var peer_path = try TestDirectory.init("cold-following-primary");
        defer peer_path.cleanup();
        var signing_path = try TestDirectory.init("cold-following-store");
        defer signing_path.cleanup();
        var peer_signer = migration.StatementSigner{
            .root = try imports.storage_db_root_signing_identity.loadOrCreate(a, std.testing.io, signing_path.path()),
            .pq = try imports.storage_db_root_signing_identity.preparePqIdentity(a, std.testing.io, signing_path.path()),
        };
        defer peer_signer.deinit();
        var peer = try db_mod.DB.open(a, peer_path.path(), .{ .identity_namespace = .{ .table_id = 7, .shard_id = 21, .range_id = 21 }, .start_optional_runtimes = false, .start_index_workers = false });
        defer peer.close();
        var mounted = owners[0];
        mounted.placement = .{ .node = 8, .store = 9, .replica = 100, .version = 2, .root = peer_signer.root.root_incarnation };
        mounted.primary_root = peer.root_incarnation;
        const receipt = receipts.OrderedApplyReceipt{ .term = 1, .index = 3 };
        var bad = mounted;
        bad.bounds[0] ^= 1;
        try std.testing.expectError(error.InvalidTimelineOwner, intent.installReplica(a, bad, &peer, receipt, 0));
        bad = mounted;
        bad.primary_root = owners[0].primary_root;
        try std.testing.expectError(error.InvalidTimelineOwner, intent.installReplica(a, bad, &peer, receipt, 0));
        bad = mounted;
        bad.placement = owners[0].placement;
        try std.testing.expectError(error.InvalidTimelineOwner, intent.installReplica(a, bad, &peer, receipt, 0));
        // The plan and placement agree but the primary still covers
        // the entire table. No baseline may be persisted at that cut.
        try std.testing.expectError(error.InvalidTimelineOwner, intent.installReplica(a, mounted, &peer, receipt, 0));
        try peer.updateRange(.{ .start = "", .end = "m" });
        const installed = try intent.installReplica(a, mounted, &peer, receipt, 0);
        try std.testing.expectEqual(timeline.lineage, installed.progress.owner.lineage);
        try std.testing.expect(!std.meta.eql(domains[0], installed.progress.owner.incarnation));
        try std.testing.expectError(error.InvalidTimelineBaseline, migration.Ack.sign(a, intent, 0, installed, &peer_signer));
        var rebound = intent;
        rebound.previous = digest;
        rebound.placement_epoch = 1;
        rebound.ranges = &.{ mounted, owners[1] };
        try std.testing.expect(rebound.sameCut(intent));
        const replacement = try migration.Ack.install(a, rebound, 21, mounted.placement, &peer, receipt, 0, &peer_signer);
        try replacement.verify(try rebound.digest(a), mounted, peer_signer.pin());
        try std.testing.expectError(error.InvalidTimelineBaseline, replacement.verify(digest, mounted, peer_signer.pin()));
    }
    for ([_]*db_mod.DB{ &left, &right }, 0..) |database, i| {
        const owner = receipts.visibility.Owner{ .lineage = timeline.lineage, .incarnation = domains[i] };
        const index: u64 = if (i == 0) 3 else 70;
        const entry = receipts.visibility.Entry{ .owner = owner, .term = 1, .index = index, .predecessor = 0 };
        const instant = T.tick(intent.baseline);
        var wrong = entry;
        wrong.owner.incarnation = domains[1 - i];
        try std.testing.expectError(error.InvalidTimelineOwner, database.applyOrderedTimelineBaseline(wrong, instant, owners[i].bounds));
        const pos = receipts.OrderedApplyReceipt{ .term = 1, .index = index };
        const route = owners[i];
        try std.testing.expectError(error.InvalidTimelineOwner, migration.Ack.install(a, intent, ids[1 - i], owners[1 - i].placement, database, pos, 0, &signer));
        const proof = try migration.Ack.install(a, intent, ids[i], route.placement, database, pos, 0, &signer);
        try proof.verify(digest, route, signer.pin());
        try std.testing.expectEqualDeep(proof, try migration.Ack.install(a, intent, ids[i], route.placement, database, pos, 0, &signer));
        const ack = try database.applyOrderedTimelineBaseline(entry, instant, route.bounds);
        try std.testing.expectEqual(instant, ack.progress.closed);
        try std.testing.expectEqual(index, ack.progress.position.index);
        try std.testing.expectEqualDeep(ack, try database.applyOrderedTimelineBaseline(entry, instant, route.bounds));
        try database.applyOrderedTimelineClose(.{ .term = 1, .index = index + 1 }, owner, T.tick(if (i == 0) 7 else 9));
        try std.testing.expectError(error.InvalidTimelineBaseline, database.applyOrderedTimelineBaseline(entry, instant, route.bounds));
        var unbound = opts;
        unbound.required_lineage = null;
        // A partially or fully installed owner set cannot authorize reads
        // without the corresponding published catalog identity.
        try std.testing.expectError(error.CatalogGenerationChanged, sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, unbound));
        try std.testing.expect(l.held == null and r.held == null);
    }
    opts.required_lineage = @as([16]u8, @splat(12));
    try std.testing.expectError(error.CatalogGenerationChanged, sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts));
    opts.required_lineage = timeline.lineage;
    for (0..2) |_| {
        var current = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts);
        defer current.deinit();
        try std.testing.expectEqual(T.tick(7), current.read_time orelse return error.MissingVisibility);
        try std.testing.expect(l.held == null and r.held == null);
    }

    // The previous cut cannot certify these unseen combinations. The idle
    // owner advances by close alone while the other replaces a document.
    const idle = receipts.visibility.Owner{ .lineage = timeline.lineage, .incarnation = domains[1] };
    const ordered = @import("../data/statement_entry.zig");
    const target: ordered.Target = .{ .table = "docs", .fence = &left_route, .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 21, .range_id = 21 } } };
    var rows = db_mod.types.BatchRequest{ .timestamp_ns = 9001, .writes = &.{.{ .key = "a", .value = "{\"n\":17}" }} };
    if (comptime @hasField(db_mod.types.BatchRequest, "source_producer")) rows.source_producer = .ordinary;
    const recovery = @import("../data/statement_route.zig");
    const install_pos = receipts.OrderedApplyReceipt{ .term = 1, .index = 3 };
    var wrong_plan = intent;
    wrong_plan.placement_epoch = 1;
    wrong_plan.previous = digest;
    try std.testing.expectError(error.InvalidTableTransitionFence, recovery.Record.fromPreparation(a, wrong_plan, digest, target, install_pos));
    var wrong_group = left_route;
    wrong_group.metadata_group_id += 1;
    var foreign_target = target;
    foreign_target.fence = &wrong_group;
    try std.testing.expectError(error.InvalidTimelineOwner, recovery.Record.fromPreparation(a, intent, digest, foreign_target, install_pos));
    var binding_cut = try recovery.Record.fromPreparation(a, intent, digest, target, install_pos);
    try recovery.verifyPrimary(&binding_cut, 21, 7, &left);
    binding_cut.bounds = owners[1].bounds;
    try std.testing.expectError(error.InvalidTimelineOwner, recovery.verifyPrimary(&binding_cut, 21, 7, &left));
    binding_cut.bounds = owners[0].bounds;
    try std.testing.expectError(error.MissingTimelineBaseline, recovery.verifyPrimary(null, 21, 7, &left));
    try std.testing.expectError(error.InvalidTimelineOwner, recovery.verifyPrimary(&binding_cut, 21, 70, &right));
    try std.testing.expectError(error.InvalidTimelinePosition, recovery.verifyPrimary(&binding_cut, 21, 3, &left));
    binding_cut.installed.index = 5;
    try std.testing.expectError(error.InvalidTimelinePosition, recovery.verifyPrimary(&binding_cut, 21, 7, &left));
    {
        // A background writer may own apply while BEGIN is sampling.
        // Contention is safe to resample before a proposal is sent.
        left.core.lockApply();
        defer left.core.unlockApply();
        try std.testing.expectError(error.RaftApplyWriterUnavailable, receipts.visibility.TimelineProbe.require(&left, timeline.lineage));
    }
    const leader = try receipts.visibility.TimelineProbe.require(&left, timeline.lineage);
    const proof12: imports.storage_read_consistency.ReadSafetyBarrier.FrozenProof = .{ .incarnation = 77, .term = 2, .applied_index = 7, .local_mount = 5 };
    const Admission = @import("../data/statement_close.zig").Admission;
    var admission = Admission.atRaftBarrier(21, timeline, proof12, 7, true);
    admission.current_term_barrier = null;
    const clock12: receipts.visibility.RowClock = .{ .lineage = timeline.lineage, .physical = 12, .dependency = T.tick(10) };
    try std.testing.expectError(error.ReadUnavailable, ordered.proposeRows(a, target, proof12, leader, admission, clock12, rows));
    admission.current_term_barrier = .{ .term = 2, .index = 7 };
    admission.mount = 6;
    try std.testing.expectError(error.NotLeader, ordered.proposeRows(a, target, proof12, leader, admission, clock12, rows));
    admission.mount = 5;
    var foreign = clock12;
    foreign.lineage[0] ^= 1;
    try std.testing.expectError(error.IncompatibleTimeline, ordered.proposeRows(a, target, proof12, leader, admission, foreign, rows));
    const row12 = try ordered.proposeRows(a, target, proof12, leader, admission, clock12, rows);
    defer a.free(row12);
    try std.testing.expectError(error.InvalidTimelineOwner, ordered.apply(a, &right, target, .{ .term = 2, .index = 90 }, row12, false));
    try ordered.apply(a, &left, target, .{ .term = 2, .index = 8 }, row12, false);
    // A newer left row and the unadvanced idle owner have no common
    // instant, although both are at their respective primary targets.
    try std.testing.expectError(error.IndexRebuilding, sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts));
    try std.testing.expect(l.held == null and r.held == null);
    const probe = try right.probeTimeline(idle.lineage) orelse return error.ExpectedIdleProbe;
    try std.testing.expectEqualDeep(idle, probe.progress.owner);
    const idle_target: ordered.Target = .{ .table = "docs", .fence = &right_route, .descriptor = .{ .lsm_root_generation = 1, .identity = .{ .table_id = 7, .shard_id = 34, .range_id = 34 } } };
    const idle_proof: imports.storage_read_consistency.ReadSafetyBarrier.FrozenProof = .{ .incarnation = 78, .term = 3, .applied_index = 94, .local_mount = 6 };
    const idle_admission = Admission.atRaftBarrier(34, timeline, idle_proof, 94, true);
    // The previous close lost its reply. Even a fresh leader with commit
    // and application caught up must reject a non-empty suffix.
    try std.testing.expect(!try ordered.admitsClose(idle_target, idle_proof, probe, idle_admission, 95));
    try std.testing.expect(try ordered.admitsClose(idle_target, idle_proof, probe, idle_admission, 94));
    const close = try ordered.encode(a, idle_target, .{ .close = probe.progress.idleClose(15) orelse return error.ExpectedIdleClose }, null);
    defer a.free(close);
    try ordered.apply(a, &right, idle_target, .{ .term = 3, .index = 95 }, close, false);
    for (0..2) |round| {
        var current = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts);
        defer current.deinit();
        try std.testing.expectEqual(T.tick(if (round == 0) 12 else 21), current.read_time orelse return error.MissingVisibility);
        try std.testing.expect(l.held == null and r.held == null);
        if (round == 0) {
            const row21 = try Stamp.encode(&left_route, .{ .rows = .{ .lineage = idle.lineage, .physical = 21 } });
            try Stamp.apply(&left, &left_route, .{ .term = 2, .index = 10 }, &row21, .{ .timestamp_ns = 21, .writes = &.{.{ .key = "a", .value = "{\"n\":38}" }} }, false);
            try Stamp.apply(&right, &right_route, .{ .term = 4, .index = 109 }, &try Stamp.encode(&right_route, .{ .close = T.tick(23) }), null, false);
        }
        var totals = query_api.QueryResponseMeta{};
        defer totals.deinit(a);
        var result = try @import("table_reads.zig").executeRankedCohort(a, &ids, request, &current, &totals);
        defer result.deinit();
        try std.testing.expectEqual(1, result.total_hits);
        try std.testing.expectEqual(0, result.hits.len);
        try std.testing.expectEqual(1, totals.aggregation_results.len);
        try std.testing.expectEqualStrings(if (round == 0) "17" else "38", totals.aggregation_results[0].value_json.?);
    }

    // Commit on the coordinator while the other owner's reservation
    // still caps visibility. Both owners can close beyond that vote.
    const tx = imports.storage_transactions;
    const id: tx.TxnId = @splat(56);
    const participants = imports.api_local_transaction_contract;
    const coordinator_key = try participants.participantIdForGroup(a, "docs", ids[0]);
    defer a.free(coordinator_key);
    const participant_key = try participants.participantIdForGroup(a, "docs", ids[1]);
    defer a.free(participant_key);
    const roster = [_][]const u8{ coordinator_key, participant_key };
    var votes: [2]tx.TimelineVote = undefined;
    var decisions: [2]tx.TimelineDecision = undefined;
    for ([_]*db_mod.DB{ &left, &right }, 0..) |database, i| {
        const owner = receipts.visibility.Owner{ .lineage = timeline.lineage, .incarnation = domains[i] };
        const index: u64 = if (i == 0) 12 else 111;
        var manager = try tx.TxnManager.init(a, database.core.store);
        defer manager.deinit();
        const destination = if (i == 0) target else idle_target;
        const before_begin = try database.probeTimeline(timeline.lineage) orelse return error.ExpectedLeaderProbe;
        var begin_proof = if (i == 0) proof12 else idle_proof;
        begin_proof.term = 5;
        begin_proof.applied_index = index - 2;
        var begin_ready = if (i == 0) admission else idle_admission;
        begin_ready.group_id = ids[i];
        begin_ready.term = 5;
        begin_ready.completed = index - 2;
        begin_ready.committed = index - 2;
        begin_ready.current_term_barrier = .{ .term = 5, .index = index - 2 };
        var start_request = db_mod.types.BatchRequest{ .transaction = .{ .begin = .{ .txn_id = id, .participants = &roster, .begin_timestamp = 100, .created_at_ns = 100, .topology_epoch = destination.fence.topology_epoch } } };
        if (comptime @hasField(@TypeOf(start_request.transaction.?.begin), "ordinary_producer")) start_request.transaction.?.begin.ordinary_producer = true;
        const start_clock = receipts.visibility.RowClock{ .lineage = timeline.lineage, .physical = 24 };
        const begin = try ordered.proposeMutation(a, destination, begin_proof, before_begin, begin_ready, index - 2, start_clock, start_request, .{}, null);
        defer a.free(begin);
        for (0..2) |_| try ordered.apply(a, database, destination, .{ .term = 5, .index = index - 1 }, begin, false);
        var command = ordered.Participant{
            .id = id,
            .groups = &ids,
            .operation = .{ .prepare = .{
                .physical = 25,
                .dependency = @bitCast(std.mem.nativeToBig(u128, @backingInt(T.tick(23)))),
                .proposed = @bitCast(std.mem.nativeToBig(u128, @backingInt(T.tick(if (i == 0) 27 else 31)))),
                .writes = &.{.{ .key = if (i == 0) "a" else "z", .value = "{\"n\":13}" }},
                .deletes = &.{},
            } },
        };
        const prepared_probe = try database.probeTimeline(timeline.lineage) orelse return error.ExpectedLeaderProbe;
        var prepare_proof = if (i == 0) proof12 else idle_proof;
        prepare_proof.term = 5;
        prepare_proof.applied_index = index - 1;
        var ready = if (i == 0) admission else idle_admission;
        ready.group_id = ids[i];
        ready.term = 5;
        ready.completed = index - 1;
        ready.committed = index - 1;
        ready.current_term_barrier = .{ .term = 5, .index = index - 1 };
        try std.testing.expectError(error.ReadUnavailable, ordered.proposeParticipant(a, destination, prepare_proof, prepared_probe, ready, index, command));
        var phase = ordered.ParticipantProbe{ .phase = .begun, .ordinal = @intCast(i), .count = 2, .timestamp = 100 };
        @memcpy(phase.groups[0..2], &ids);
        const vote_clock = receipts.visibility.RowClock{ .lineage = timeline.lineage, .physical = if (i == 0) 27 else 31, .dependency = T.tick(23) };
        var prepare_request = db_mod.types.BatchRequest{ .timestamp_ns = 25, .writes = &.{.{ .key = command.operation.prepare.writes[0].key, .value = command.operation.prepare.writes[0].value }}, .transaction = .{ .prepare = .{ .txn_id = id, .topology_epoch = destination.fence.topology_epoch } } };
        if (comptime @hasField(@TypeOf(prepare_request.transaction.?.prepare), "ordinary_producer")) prepare_request.transaction.?.prepare.ordinary_producer = true;
        try std.testing.expectError(error.InvalidTimelineVote, ordered.proposeMutation(a, destination, prepare_proof, prepared_probe, ready, index - 1, vote_clock, prepare_request, .{}, null));
        const canonical = try ordered.proposeMutation(a, destination, prepare_proof, prepared_probe, ready, index - 1, vote_clock, prepare_request, phase, null);
        defer a.free(canonical);
        const owner_digest = try destination.catalogDigest(a);
        var staged = try ordered.StagedPrepare.init(a, destination, prepare_proof, prepared_probe, vote_clock, prepare_request, phase);
        defer staged.deinit(a);
        try std.testing.expectError(error.ReadUnavailable, staged.take(destination, ready, index, prepare_request, owner_digest));
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(destination, ready, index - 1, prepare_request, @splat(0)));
        const prepare = try staged.take(destination, ready, index - 1, prepare_request, owner_digest);
        defer a.free(prepare);
        try std.testing.expectEqualSlices(u8, canonical, prepare);
        try std.testing.expectError(error.InvalidTimelineVote, staged.take(destination, ready, index - 1, prepare_request, owner_digest));
        var participant_entry = try ordered.decode(a, destination, prepare);
        defer participant_entry.deinit(a);
        try std.testing.expect(participant_entry.rows == null);
        const body = participant_entry.participant_body.?;
        body[0] ^= 1;
        const position: receipts.OrderedApplyReceipt = .{ .term = 5, .index = index };
        try std.testing.expectError(error.InvalidTimelineRecord, ordered.applyParticipant(a, database, destination.table, destination.fence, position, &participant_entry.stamp, body));
        command.groups = &.{ ids[i], ids[i] };
        try std.testing.expectError(error.InvalidTimelineVote, ordered.encodeParticipant(a, destination, command));
        command.groups = if (i == 0) &.{ ids[0], 99 } else &.{ 99, ids[1] };
        const mismatch = try ordered.encodeParticipant(a, destination, command);
        defer a.free(mismatch);
        try std.testing.expectError(error.InvalidTimelineVote, ordered.apply(a, database, destination, position, mismatch, false));
        try std.testing.expect(!try manager.hasIntents(id));
        for (0..2) |_| try ordered.apply(a, database, destination, position, prepare, false);
        // The coordinator closes behind the eventual decision, the
        // follower ahead. Resolution must make 31 readable on both without
        // a subsequent close, and must preserve the follower's later floor.
        try database.applyOrderedTimelineClose(.{ .term = 5, .index = index + 1 }, owner, T.tick(if (i == 0) 28 else 41));
        var other_owner = owner;
        other_owner.incarnation = domains[1 - i];
        try std.testing.expectError(error.InvalidTimelineOwner, manager.readTimelineVote(id, other_owner, &roster, roster[i]));
        try std.testing.expectError(error.InvalidTimelineVote, manager.readTimelineVote(id, owner, &.{ "left", "other" }, roster[i]));
        try std.testing.expectError(error.InvalidTimelineVote, manager.readTimelineVote(id, owner, &roster, roster[1 - i]));
        votes[i] = try manager.readTimelineVote(id, owner, &roster, roster[i]);
        decisions[i] = .{ .entry = .{ .owner = owner, .term = 6, .index = index + 2, .predecessor = index + 1 }, .commit = null };
    }
    try std.testing.expectEqual(T.tick(31), votes[1].at);
    // Both votes remain unresolved. Read the complete pre-commit image.
    try std.testing.expect((try left.tryStatementReadFence()) == null);
    {
        var before_vote = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts);
        defer before_vote.deinit();
        try std.testing.expect(@backingInt(before_vote.read_time orelse return error.MissingVisibility) < @backingInt(votes[0].at));
        var previous = query_api.QueryResponseMeta{};
        defer previous.deinit(a);
        var old_rows = try @import("table_reads.zig").executeRankedCohort(a, &ids, request, &before_vote, &previous);
        defer old_rows.deinit();
        try std.testing.expectEqual(1, old_rows.total_hits);
        try std.testing.expectEqual(1, previous.aggregation_results.len);
        try std.testing.expectEqualStrings("38", previous.aggregation_results[0].value_json.?);
    }
    // Use the owners' durable participant state for every decision and
    // completion. Inject individual stale or malformed replies through Peer.
    const ParticipantReader = struct {
        stores: [2]*db_mod.DB,
        owners: [2]tx.RecoveryOwner,
        members: [2][]const u8,
        groups: [2]u64,

        pub fn read(self: @This(), group: u64, requested: tx.TxnId) !ordered.ParticipantProbe {
            const index = std.mem.indexOfScalar(u64, &self.groups, group) orelse return error.InvalidTimelineOwner;
            var view = try self.stores[index].core.store.beginReadTxn();
            defer view.abort();
            const state = tx.ParticipantState.read(std.testing.allocator, &view, self.owners[index], requested, self.members[index]) catch |err| switch (err) {
                error.TxnNotFound => return .{},
                else => return err,
            };
            defer state.deinit(std.testing.allocator);
            var result = ordered.ParticipantProbe{
                .phase = switch (state.phase) {
                    .aborted => .aborted,
                    .committed => .committed,
                    .begun => .begun,
                    .prepared => .prepared,
                },
                .timestamp = state.timestamp,
                .created_at = state.created_at,
                .ordinal = state.ordinal,
                .count = @intCast(state.members.len),
                .retired = @intFromBool(state.retired),
                .certified = @intFromBool(state.certified),
            };
            if (state.logical) |instant| std.mem.writeInt(u128, &result.logical, @backingInt(instant), .big);
            try std.testing.expectEqual(self.members.len, state.members.len);
            for (state.members, self.members, self.groups, 0..) |member, expected, group_id, n| {
                try std.testing.expectEqualStrings(expected, member);
                result.groups[n] = group_id;
            }
            try result.validate(group);
            return result;
        }
    };
    const live = ParticipantReader{ .stores = .{ &left, &right }, .owners = .{ decisions[0].entry.owner, decisions[1].entry.owner }, .members = roster, .groups = ids };
    const Peer = struct {
        sample: ordered.ParticipantProbe,
        expected: tx.TxnId,
        pub fn read(self: @This(), group: u64, requested: tx.TxnId) !ordered.ParticipantProbe {
            if (!std.meta.eql(self.expected, requested) or self.sample.groups[self.sample.ordinal] != group) return error.InvalidTimelineOwner;
            return self.sample;
        }
    };
    const Confirmation = struct {
        latest: Peer,
        reads: usize = 0,
        failed: ?anyerror = null,

        pub fn readCurrent(self: *@This(), group: u64, requested: tx.TxnId) !ordered.ParticipantProbe {
            self.reads += 1;
            if (self.failed) |err| return err;
            return self.latest.read(group, requested);
        }
    };
    const replies = [_]ordered.ParticipantProbe{ try live.read(ids[0], id), try live.read(ids[1], id) };
    // Keep the original StatementWrite stack budget. Normal resolution
    // reuses the append observation. A missed BEGIN retains one complete
    // group and lineage roster in place of the inactive prepare votes.
    try std.testing.expect(@sizeOf(ordered.DecisionPlan) <= @sizeOf([64]u64) + @sizeOf([64][16]u8) + 128);
    const commit_plan = try ordered.DecisionPlan.collect(id, true, 200, replies[0], live);
    for (votes, 0..) |vote, i| try std.testing.expectEqual(@backingInt(vote.at), std.mem.readInt(u128, &commit_plan.resolve.evidence.votes[i], .big));
    try std.testing.expectEqual(@backingInt(votes[1].at), std.mem.readInt(u128, &commit_plan.resolve.logical.?, .big));
    const resolve_request = db_mod.types.BatchRequest{ .transaction = .{ .resolve = .{ .txn_id = id, .status = .committed, .commit_version = 200 } } };
    var commit_proof = proof12;
    commit_proof.applied_index = 13;
    commit_proof.term = 6;
    var commit_ready = admission;
    commit_ready.completed = 13;
    commit_ready.committed = 13;
    commit_ready.term = 6;
    commit_ready.current_term_barrier = .{ .term = 6, .index = 13 };
    const commit_probe = try left.probeTimeline(timeline.lineage) orelse return error.ExpectedLeaderProbe;
    var changed = replies[0];
    std.mem.writeInt(u128, &changed.logical, @backingInt(T.tick(28)), .big);
    try std.testing.expectError(error.InvalidTimelineVote, ordered.proposeMutation(a, target, commit_proof, commit_probe, commit_ready, 13, clock12, resolve_request, changed, &commit_plan));
    {
        var unverified = commit_plan;
        unverified.resolve.evidence = .none;
        try std.testing.expectError(error.InvalidTimelineVote, ordered.proposeMutation(a, target, commit_proof, commit_probe, commit_ready, 13, clock12, resolve_request, replies[0], &unverified));
    }
    const leader_bytes = try ordered.proposeMutation(a, target, commit_proof, commit_probe, commit_ready, 13, clock12, resolve_request, replies[0], &commit_plan);
    defer a.free(leader_bytes);
    // A valid reply from the requested group cannot reorder the roster.
    var peer = Peer{ .sample = replies[0], .expected = id };
    std.mem.swap(u64, &peer.sample.groups[0], &peer.sample.groups[1]);
    try peer.sample.validate(ids[1]);
    try std.testing.expectError(error.InvalidTimelineDecision, ordered.DecisionPlan.collect(id, true, 200, replies[0], peer));
    peer.sample = replies[1];
    peer.sample.phase = .begun;
    peer.sample.logical = @splat(0);
    try std.testing.expectError(error.IncompletePrepare, ordered.DecisionPlan.collect(id, true, 200, replies[0], peer));
    peer.sample = replies[1];
    peer.sample.groups[0] = 99;
    try std.testing.expectError(error.InvalidTimelineDecision, ordered.DecisionPlan.collect(id, true, 200, replies[0], peer));
    for (0..2) |_| try ordered.apply(a, &left, target, .{ .term = 6, .index = 14 }, leader_bytes, false);
    try std.testing.expectError(error.IndexRebuilding, sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts));
    try std.testing.expect(l.held == null and r.held == null);
    {
        var manager = try tx.TxnManager.init(a, left.core.store);
        defer manager.deinit();
        try std.testing.expectError(error.InvalidTimelineVote, manager.readTimelineVote(id, decisions[0].entry.owner, &roster, roster[0]));
        const page = try manager.listTransactionsPage(a, null, 64);
        defer a.free(page.items);
        try std.testing.expectEqual(1, page.items.len);
        const recovered = try manager.readRecoveryDecision(a, page.items[0]);
        defer recovered.deinit(a);
        decisions[1].commit = recovered.logical;
        const wrong = [_][]const u8{ coordinator_key, "foreign" };
        decisions[1].route = .{ .roster = &wrong, .ordinal = 1 };
        try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(recovered.id, recovered.resolutionTimestamp(), decisions[1]));
        try std.testing.expectError(error.InvalidTimelineOwner, recovered.delivery(decisions[1].entry.owner, participant_key, decisions[1].entry));
        try std.testing.expectError(error.InvalidTimelineDecision, recovered.delivery(decisions[0].entry.owner, coordinator_key, decisions[1].entry));
        try std.testing.expectError(error.InvalidTimelineDecision, recovered.delivery(decisions[0].entry.owner, "absent", decisions[1].entry));
        decisions[1] = try recovered.delivery(decisions[0].entry.owner, participant_key, decisions[1].entry);
        peer.sample = replies[1];
        try std.testing.expectError(error.InvalidTimelineOwner, ordered.DecisionPlan.collect(id, true, 200, replies[1], peer));
        peer.sample = replies[0];
        try std.testing.expectError(error.InvalidTimelineDecision, ordered.DecisionPlan.collect(id, true, 200, replies[1], peer));
        const follower_plan = try ordered.DecisionPlan.collect(id, true, 200, replies[1], live);
        try std.testing.expectError(error.InvalidTimelineOwner, follower_plan.encode(a, target, &replies[1]));
        var redirected = replies[1];
        redirected.lineages[0] = @splat(1);
        redirected.lineages[1] = @splat(2);
        try std.testing.expectError(error.InvalidTimelineDecision, follower_plan.encode(a, idle_target, &redirected));
        const delivery = try follower_plan.encode(a, idle_target, &replies[1]);
        defer a.free(delivery);
        var decoded = try ordered.decode(a, idle_target, delivery);
        defer decoded.deinit(a);
        try std.testing.expect(decoded.rows == null);
        try std.testing.expectEqual(@backingInt(recovered.logical.?), std.mem.readInt(u128, &decoded.participant_commit.?, .big));
        for (0..2) |_| try ordered.apply(a, &right, idle_target, .{ .term = 6, .index = 113 }, delivery, false);
        // A foreground collector read the prepared follower and the durable
        // coordinator. Recovery applied the delivery before the collector
        // refreshed its prefix. Only an independent proof may suppress append.
        const resolved = try live.read(ids[1], id);
        var confirmation = Confirmation{ .latest = .{ .expected = id, .sample = resolved } };
        const confirm = ordered.confirmReplay;
        try std.testing.expect(!try confirm(a, idle_target.table, ids[1], resolve_request, replies[1], null, &confirmation));
        try std.testing.expectEqual(0, confirmation.reads);
        try std.testing.expect(try confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        try std.testing.expectEqual(1, confirmation.reads);
        confirmation.failed = error.Canceled;
        try std.testing.expectError(error.Canceled, confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        confirmation.failed = null;
        confirmation.latest.sample = replies[1];
        try std.testing.expectError(error.ReadUnavailable, confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        confirmation.latest.sample = resolved;
        confirmation.latest.sample.groups[0] += 100;
        try std.testing.expectError(error.InvalidTimelineDecision, confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        confirmation.latest.sample = resolved;
        confirmation.latest.sample.logical = @splat(9);
        try std.testing.expectError(error.DecisionConflict, confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        confirmation.latest.sample = resolved;
        confirmation.latest.sample.timestamp += 1;
        try std.testing.expectError(error.DecisionConflict, confirm(a, idle_target.table, ids[1], resolve_request, resolved, &follower_plan, &confirmation));
        decisions[1].route = .{ .roster = &wrong, .ordinal = 1 };
        try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(recovered.id, recovered.resolutionTimestamp(), decisions[1]));
    }
    var final = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &parts, &ids, opts);
    defer final.deinit();
    try std.testing.expectEqual(T.tick(31), final.read_time orelse return error.MissingVisibility);
    try std.testing.expectEqual(T.tick(31), (try left.probeTimeline(timeline.lineage)).?.progress.closed);
    try std.testing.expectEqual(T.tick(41), (try right.probeTimeline(timeline.lineage)).?.progress.closed);
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(a);
    var reduced = try @import("table_reads.zig").executeRankedCohort(a, &ids, request, &final, &meta);
    defer reduced.deinit();
    try std.testing.expectEqual(2, reduced.total_hits);
    try std.testing.expectEqual(1, meta.aggregation_results.len);
    try std.testing.expectEqualStrings("26", meta.aggregation_results[0].value_json.?);

    // A second follower shares the same role, never the first one's vote.
    const three = [_][]const u8{ "left", "right", "third" };
    const next_id: tx.TxnId = @splat(57);
    var follower = try tx.TxnManager.init(a, right.core.store);
    defer follower.deinit();
    _ = try right.beginReplicatedTransactionAtOrderedReceipt(next_id, 201, 201, &three, false, false, .{ .term = 6, .index = 114 });
    const right_owner = decisions[1].entry.owner;
    try right.prepareTimelineVote(next_id, &.{}, &.{"z"}, .{
        .ordinal = 1,
        .entry = .{ .owner = right_owner, .term = 6, .index = 115, .predecessor = 114 },
        .assignment = .{ .physical = 42, .dependency = T.tick(41), .proposed = T.tick(43) },
    });
    try std.testing.expectError(error.InvalidTimelineVote, follower.readTimelineVote(next_id, right_owner, &three, "third"));
    try std.testing.expectEqual(T.tick(43), (try follower.readTimelineVote(next_id, right_owner, &three, "right")).at);
    var abort = tx.TimelineDecision{
        .entry = .{ .owner = right_owner, .term = 6, .index = 116, .predecessor = 115 },
        .commit = null,
        .route = .{ .roster = &three, .ordinal = 2 },
    };
    try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(next_id, 202, abort));
    try std.testing.expect(try follower.hasIntents(next_id));
    var unbound = abort;
    unbound.route = null;
    try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(next_id, 202, unbound));
    abort.route.?.ordinal = 1;
    try right.resolveTimelineDecision(next_id, 202, abort);
    try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(next_id, 202, unbound));
    abort.route.?.ordinal = 2;
    try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(next_id, 202, abort));
    abort.entry.index += 1;
    abort.entry.predecessor += 1;
    try std.testing.expectError(error.InvalidTimelineDecision, right.resolveTimelineDecision(next_id, 202, abort));
    abort.route.?.ordinal = 1;
    try right.resolveTimelineDecision(next_id, 202, abort);

    // A failed prepare can leave BEGIN at both owners. Recover the
    // coordinator's actual abort time, including after a term change.
    const aborted_id: tx.TxnId = @splat(58);
    for ([_]*db_mod.DB{ &left, &right }, 0..) |database, i| {
        const destination = if (i == 0) target else idle_target;
        const start = try ordered.encodeParticipant(a, destination, .{
            .id = aborted_id,
            .groups = &ids,
            .operation = .{ .begin = .{ .timestamp = 210, .created = 210 } },
        });
        defer a.free(start);
        try ordered.apply(a, database, destination, .{ .term = 7, .index = if (i == 0) 15 else 118 }, start, false);
    }
    const abort_local = try live.read(ids[0], aborted_id);
    const abort_plan = try ordered.DecisionPlan.collect(aborted_id, false, 220, abort_local, live);
    const aborted = try abort_plan.encode(a, target, &abort_local);
    defer a.free(aborted);
    for (0..2) |_| try ordered.apply(a, &left, target, .{ .term = 7, .index = 16 }, aborted, false);
    var durable = try left.core.store.beginReadTxn();
    defer durable.abort();
    const outcome = try tx.CoordinatorDecision.read(a, &durable, aborted_id);
    defer outcome.deinit(a);
    const abort_sample = try live.read(ids[0], aborted_id);
    for (0..2) |_| try std.testing.expectError(error.IncompleteDelivery, ordered.DecisionPlan.collectCompletion(aborted_id, ids[0], abort_sample, live));
    var wrong_owner = live;
    wrong_owner.stores[1] = &left;
    try std.testing.expectError(error.InvalidTimelineOwner, ordered.DecisionPlan.collectCompletion(aborted_id, ids[0], abort_sample, wrong_owner));
    const abort_receipt = try outcome.delivery(outcome.owner, participant_key, .{ .owner = right_owner, .term = 8, .index = 119, .predecessor = 118 });
    try std.testing.expectError(error.MissingTimelineDecision, tx.verifyDecisionReplay(right.core.store, aborted_id, outcome.resolutionTimestamp(), abort_receipt));
    const notice_local = try live.read(ids[1], aborted_id);
    const notice_plan = try ordered.DecisionPlan.collect(aborted_id, false, outcome.resolutionTimestamp(), notice_local, live);
    const notice = try notice_plan.encode(a, idle_target, &notice_local);
    defer a.free(notice);
    var decoded_abort = try ordered.decode(a, idle_target, notice);
    defer decoded_abort.deinit(a);
    try std.testing.expect(decoded_abort.rows == null and decoded_abort.participant_commit == null);
    for (0..2) |_| try ordered.apply(a, &right, idle_target, .{ .term = 8, .index = 119 }, notice, false);
    try std.testing.expectEqual(tx.TxnStatus.aborted, try follower.getTransactionStatus(aborted_id));
    try tx.verifyDecisionReplay(right.core.store, aborted_id, outcome.resolutionTimestamp(), abort_receipt);
    // Recover both outcomes after losing the coordinator before any ACK.
    const committed = try tx.CoordinatorDecision.read(a, &durable, id);
    defer committed.deinit(a);
    for ([_]tx.CoordinatorDecision{ outcome, committed }, 0..) |terminal, offset| {
        try std.testing.expectError(error.TimelineDecisionRequired, follower.markParticipantResolved(terminal.id, roster[1]));
        try std.testing.expectError(error.TimelineDecisionRequired, follower.markParticipantsResolvedExtraBatch(terminal.id, &roster, .{}));
        const pending_seal = try live.read(ids[0], terminal.id);
        var after_release = try live.read(ids[1], terminal.id);
        const prior = Peer{ .expected = terminal.id, .sample = pending_seal };
        try std.testing.expectError(error.IncompleteDelivery, ordered.DecisionPlan.collectCompletion(terminal.id, ids[1], after_release, live));
        const sealing = try ordered.DecisionPlan.collectCompletion(terminal.id, ids[0], pending_seal, live);
        try std.testing.expectError(error.InvalidTimelineDecision, sealing.encodeCompletion(a, idle_target, after_release));
        const seal = try sealing.encodeCompletion(a, target, pending_seal);
        defer a.free(seal);
        const seal_index: u64 = 17 + 2 * offset;
        try ordered.apply(a, &left, target, .{ .term = 9, .index = seal_index }, seal, false);
        try std.testing.expect(!try left.cleanupTransactionMetadataIfEligible(terminal.id, 1000, 1000));
        try std.testing.expectEqual(terminal.resolutionTimestamp(), after_release.timestamp);
        if (terminal.logical != null) {
            // Recovery delivered at .write. A foreground retry must not append
            // a second resolution, but its own index barrier still applies.
            const ReplayOwner = struct {
                expected_group: u64,
                expected_table: []const u8,
                blocked: bool = true,
                calls: usize = 0,
                pub fn waitForCurrentSyncGroupLocalWithContext(self: *@This(), group: u64, table: []const u8, level: db_mod.types.SyncLevel, context: imports.api_operation.RequestContext) !void {
                    try std.testing.expectEqual(self.expected_group, group);
                    try std.testing.expectEqualStrings(self.expected_table, table);
                    try std.testing.expect(level == .full_index);
                    try context.cancellation.check();
                    self.calls += 1;
                    if (self.blocked) return error.StorageReadTemporarilyUnavailable;
                }
            };
            var replay_owner = ReplayOwner{ .expected_group = ids[1], .expected_table = idle_target.table };
            const wait: @import("../data/visibility_wait.zig").VisibilityWait = .{
                .clock = imports.api_routing_budget.RoutingBudget.initIo(null, std.testing.io),
                .cancellation = .none,
            };
            var retry = resolve_request;
            retry.sync_level = .write;
            try std.testing.expect(try ordered.terminalReplay(a, idle_target.table, ids[1], retry, after_release));
            try wait.waitOwner(&replay_owner, ids[1], idle_target.table, retry.sync_level);
            try std.testing.expectEqual(@as(usize, 0), replay_owner.calls);
            retry.sync_level = .full_index;
            try std.testing.expect(try ordered.terminalReplay(a, idle_target.table, ids[1], retry, after_release));
            try std.testing.expectError(error.EnrichmentRetryInProgress, wait.waitOwner(&replay_owner, ids[1], idle_target.table, retry.sync_level));
            replay_owner.blocked = false;
            try wait.waitOwner(&replay_owner, ids[1], idle_target.table, retry.sync_level);
            try std.testing.expectEqual(@as(usize, 2), replay_owner.calls);
        }
        const coordinator_sample = try live.read(ids[0], terminal.id);
        try std.testing.expectEqual(1, coordinator_sample.certified);
        const seal_retry = db_mod.types.BatchRequest{ .transaction = .{ .acknowledge_many = .{ .txn_id = terminal.id, .participants = roster[0..1] } } };
        try std.testing.expect(ordered.needsReplayConfirmation(a, target.table, ids[0], seal_retry, coordinator_sample));
        try std.testing.expect(!ordered.needsReplayConfirmation(a, target.table, ids[0], seal_retry, pending_seal));
        try std.testing.expect(try ordered.terminalReplay(a, target.table, ids[0], seal_retry, coordinator_sample));
        var confirmation = Confirmation{ .latest = .{ .expected = terminal.id, .sample = coordinator_sample } };
        try std.testing.expect(try ordered.confirmReplay(a, target.table, ids[0], seal_retry, coordinator_sample, &sealing, &confirmation));
        // The same outcome and roster cannot substitute for the requested operation.
        const resolution = if (terminal.logical != null) &commit_plan else &abort_plan;
        try std.testing.expectError(error.InvalidTimelineDecision, ordered.confirmReplay(a, target.table, ids[0], seal_retry, coordinator_sample, resolution, &confirmation));
        if (terminal.logical != null)
            try std.testing.expectError(error.InvalidTimelineDecision, ordered.confirmReplay(a, target.table, ids[0], resolve_request, coordinator_sample, &sealing, &confirmation));
        confirmation.latest.sample = pending_seal;
        try std.testing.expectError(error.ReadUnavailable, ordered.confirmReplay(a, target.table, ids[0], seal_retry, coordinator_sample, &sealing, &confirmation));
        const retire_retry = db_mod.types.BatchRequest{ .transaction = .{ .acknowledge_many = .{ .txn_id = terminal.id, .participants = &roster } } };
        try std.testing.expect(ordered.needsReplayConfirmation(a, target.table, ids[0], retire_retry, pending_seal));
        try std.testing.expect(!ordered.needsReplayConfirmation(a, target.table, ids[1], retire_retry, after_release));
        try std.testing.expect(!ordered.needsReplayConfirmation(a, target.table, ids[0], retire_retry, coordinator_sample));
        try std.testing.expect(!try ordered.terminalReplay(a, target.table, ids[0], retire_retry, coordinator_sample));
        {
            // Sampled before the seal, but the follower already retired
            // while we were reading it. Neither an unchanged coordinator
            // nor a retired follower alone can prove the local operation.
            const check_completion = ordered.DecisionPlan.completionOrReplay;
            var ahead = after_release;
            ahead.retired = 1;
            const retired_peer = Peer{ .expected = terminal.id, .sample = ahead };
            var local_receipt = Confirmation{ .latest = prior };
            try std.testing.expectError(error.ReadUnavailable, check_completion(a, target.table, ids[0], seal_retry, pending_seal, retired_peer, &local_receipt));
            local_receipt.latest.sample = coordinator_sample;
            try std.testing.expect(try check_completion(a, target.table, ids[0], seal_retry, pending_seal, retired_peer, &local_receipt) == null);
            try std.testing.expectEqual(2, local_receipt.reads);
            local_receipt.latest.sample.timestamp += 1;
            try std.testing.expectError(error.InvalidTimelineDecision, check_completion(a, target.table, ids[0], seal_retry, pending_seal, retired_peer, &local_receipt));
            local_receipt.failed = error.Canceled;
            try std.testing.expectError(error.Canceled, check_completion(a, target.table, ids[0], seal_retry, pending_seal, retired_peer, &local_receipt));

            // The opposite race sees a retired coordinator during follower
            // delivery. Never upgrade an incomplete roster to a receipt.
            var done = coordinator_sample;
            done.retired = 1;
            const retired_owner = Peer{ .expected = terminal.id, .sample = done };
            var follower_receipt = Confirmation{ .latest = retired_peer };
            try std.testing.expectError(error.IncompleteDelivery, check_completion(a, target.table, ids[1], retire_retry, after_release, prior, &follower_receipt));
            try std.testing.expectEqual(0, follower_receipt.reads);
            try std.testing.expect(try check_completion(a, target.table, ids[1], retire_retry, after_release, retired_owner, &follower_receipt) == null);
            try std.testing.expectEqual(1, follower_receipt.reads);
        }
        var mixed_retry = seal_retry;
        mixed_retry.deletes = &.{"outside-transaction"};
        try std.testing.expect(ordered.needsReplayConfirmation(a, target.table, ids[0], mixed_retry, coordinator_sample));
        try std.testing.expectError(error.UnsupportedTimelineEffect, ordered.terminalReplay(a, target.table, ids[0], mixed_retry, coordinator_sample));
        try std.testing.expectError(error.InvalidTimelineDecision, sealing.encodeCompletion(a, target, coordinator_sample));
        try std.testing.expectError(error.IncompleteDelivery, ordered.DecisionPlan.collectCompletion(terminal.id, ids[0], coordinator_sample, live));
        for ([_]*db_mod.DB{ &right, &left }, 0..) |database, i| {
            const destination = if (i == 0) idle_target else target;
            // Recover the certificate independently of the follower receipt.
            var checkpoint = try left.core.store.beginReadTxn();
            defer checkpoint.abort();
            const sealed = try tx.CoordinatorDecision.read(a, &checkpoint, terminal.id);
            defer sealed.deinit(a);
            try std.testing.expect(sealed.certified);
            var remote = Peer{ .expected = sealed.id, .sample = after_release };
            remote.sample.timestamp += 1;
            try std.testing.expectError(error.InvalidTimelineDecision, ordered.DecisionPlan.collectCompletion(sealed.id, ids[0], coordinator_sample, remote));
            const group = destination.fence.route.group_id;
            const here = try live.read(group, sealed.id);
            const retirement = try ordered.DecisionPlan.collectCompletion(sealed.id, group, here, live);
            const ack = try retirement.encodeCompletion(a, destination, here);
            defer a.free(ack);
            const base: u64 = if (i == 0) 120 else 18 + offset;
            for (0..2) |_| try ordered.apply(a, database, destination, .{ .term = 9, .index = base + offset }, ack, false);
            var ledger = try tx.TxnManager.init(a, database.core.store);
            defer ledger.deinit();
            const pending = try ledger.getUnresolvedParticipants(a, terminal.id);
            defer tx.freeParticipantList(a, pending);
            try std.testing.expectEqual(0, pending.len);
            if (i == 0) {
                // Lose the original reply. A replacement coordinator must
                // reconstruct retirement after ordinary follower GC.
                try std.testing.expect(try right.cleanupTransactionMetadataIfEligible(terminal.id, 1000, 1000));
                after_release = try live.read(ids[1], terminal.id);
                try std.testing.expectEqual(1, after_release.retired);
                try std.testing.expect(ordered.needsReplayConfirmation(a, target.table, ids[1], retire_retry, after_release));
                try std.testing.expect(try ordered.terminalReplay(a, target.table, ids[1], retire_retry, after_release));
                try ordered.apply(a, &right, idle_target, .{ .term = 9, .index = base + offset }, ack, false);
                try std.testing.expectError(error.MissingTimelineDecision, ordered.apply(a, &right, idle_target, .{ .term = 9, .index = base + offset + 1 }, ack, false));
            }
        }
    }
    // The coordinator can lose the first follower's BEGIN entirely.
    // Never infer success from absence or a successful proposal.
    const missed: tx.TxnId = @splat(59);
    const start_missed = ordered.Participant{ .id = missed, .groups = &ids, .operation = .{ .begin = .{ .timestamp = 230, .created = 230 } } };
    const started = try ordered.encodeParticipant(a, target, start_missed);
    defer a.free(started);
    try ordered.apply(a, &left, target, .{ .term = 9, .index = 21 }, started, false);
    const cancel_local = try live.read(ids[0], missed);
    const cancel_plan = try ordered.DecisionPlan.collect(missed, false, 240, cancel_local, live);
    const cancel = try cancel_plan.encode(a, target, &cancel_local);
    defer a.free(cancel);
    try ordered.apply(a, &left, target, .{ .term = 9, .index = 22 }, cancel, false);
    var restarted = try left.core.store.beginReadTxn();
    defer restarted.abort();
    const cancelled = try tx.CoordinatorDecision.read(a, &restarted, missed);
    defer cancelled.deinit(a);
    // The missing participant cannot authorize its own abort. Its
    // recovery request must match the live coordinator's durable outcome.
    const cancel_version = cancelled.resolutionTimestamp();
    const coordinator = Peer{ .expected = missed, .sample = try live.read(ids[0], missed) };
    const absent = try live.read(ids[1], missed);
    try std.testing.expectEqual(.absent, absent.phase);
    try std.testing.expectError(error.IncompleteDelivery, ordered.DecisionPlan.collectCompletion(missed, ids[0], coordinator.sample, live));
    const recover_abort = ordered.DecisionPlan.recoverMissingAbort;
    try std.testing.expectError(error.InvalidTimelineDecision, recover_abort(missed, cancel_version, ids[1], ids[1], .{}, coordinator));
    try std.testing.expectError(error.InvalidTimelineOwner, recover_abort(missed, cancel_version, 999, ids[0], .{}, coordinator));
    try std.testing.expectError(error.InvalidTimelineDecision, recover_abort(missed, cancel_version + 1, ids[1], ids[0], .{}, coordinator));
    const from_hint = try recover_abort(missed, cancel_version, ids[1], ids[0], absent, live);
    const delivered_abort = try from_hint.encode(a, idle_target, &absent);
    defer a.free(delivered_abort);
    const collect_missing = ordered.DecisionPlan.collectMissingAbort;
    try std.testing.expectError(error.InvalidTimelineOwner, collect_missing(missed, cancel_version, ids[0], &ids, .{}, coordinator));
    try std.testing.expectError(error.InvalidTimelineOwner, collect_missing(missed, cancel_version, 999, &ids, .{}, coordinator));
    try std.testing.expectError(error.InvalidTimelineDecision, collect_missing(missed, cancel_version + 1, ids[1], &ids, .{}, coordinator));
    try std.testing.expectError(error.InvalidTimelineDecision, collect_missing(missed, cancel_version, 999, &.{ ids[0], 999 }, .{}, coordinator));
    try std.testing.expectError(error.DecisionConflict, collect_missing(missed, cancel_version, ids[1], &ids, replies[1], coordinator));
    var untrusted = coordinator;
    untrusted.sample.phase = .begun;
    try std.testing.expectError(error.InvalidTimelineDecision, collect_missing(missed, cancel_version, ids[1], &ids, .{}, untrusted));
    untrusted.sample.phase = .committed;
    untrusted.sample.logical = replies[0].logical;
    try std.testing.expectError(error.InvalidTimelineDecision, collect_missing(missed, cancel_version, ids[1], &ids, .{}, untrusted));
    untrusted = coordinator;
    untrusted.sample.certified = 1;
    try std.testing.expectError(error.InvalidTimelineDecision, collect_missing(missed, cancel_version, ids[1], &ids, .{}, untrusted));
    const missed_plan = try collect_missing(missed, cancel_version, ids[1], &ids, absent, live);
    try std.testing.expectError(error.InvalidTimelineOwner, missed_plan.encode(a, target, &absent));
    for (0..5) |i| {
        var altered = missed_plan;
        const evidence = &altered.resolve.evidence.missing_abort;
        switch (i) {
            0 => altered.resolve.id[0] ^= 1,
            1 => altered.resolve.binding[0] ^= 1,
            2 => altered.resolve.timestamp += 1,
            3 => evidence.groups[1] += 1,
            else => evidence.lineages[1][0] ^= 1,
        }
        try std.testing.expectError(error.InvalidTimelineDecision, altered.encode(a, idle_target, &absent));
    }
    var missed_proof = idle_proof;
    missed_proof.term = 10;
    missed_proof.applied_index = 121;
    var missed_ready = idle_admission;
    missed_ready.term = 10;
    missed_ready.completed = 121;
    missed_ready.committed = 121;
    missed_ready.current_term_barrier = .{ .term = 10, .index = 121 };
    const missed_probe = try right.probeTimeline(timeline.lineage) orelse return error.ExpectedLeaderProbe;
    const missed_request = db_mod.types.BatchRequest{ .transaction = .{ .resolve = .{ .statement_abort_group = ids[0], .txn_id = missed, .status = .aborted, .commit_version = cancel_version } } };
    try std.testing.expectError(error.InvalidTimelineDecision, ordered.proposeMutation(a, idle_target, missed_proof, missed_probe, missed_ready, 121, clock12, missed_request, replies[1], &missed_plan));
    const planned = try ordered.proposeMutation(a, idle_target, missed_proof, missed_probe, missed_ready, 121, clock12, missed_request, .{}, &missed_plan);
    defer a.free(planned);
    try std.testing.expectEqualSlices(u8, delivered_abort, planned);
    for ([_]u64{ 122, 122, 123 }) |index| try ordered.apply(a, &right, idle_target, .{ .term = 10, .index = index }, planned, false);
    try std.testing.expectEqual(tx.TxnStatus.aborted, try follower.getTransactionStatus(missed));
    try std.testing.expect(!try follower.hasIntents(missed));
    const late = try ordered.encodeParticipant(a, idle_target, start_missed);
    defer a.free(late);
    try std.testing.expectError(error.DecisionConflict, ordered.apply(a, &right, idle_target, .{ .term = 10, .index = 124 }, late, false));
    const recovered_completion = try ordered.DecisionPlan.collectCompletion(missed, ids[0], coordinator.sample, live);
    const abort_seal = try recovered_completion.encodeCompletion(a, target, try live.read(ids[0], missed));
    defer a.free(abort_seal);
    try ordered.apply(a, &left, target, .{ .term = 10, .index = 23 }, abort_seal, false);
    const sealed_cancel = try live.read(ids[0], missed);
    try std.testing.expectEqual(1, sealed_cancel.certified);
    const delivered = try live.read(ids[1], missed);
    const release = try ordered.DecisionPlan.collectCompletion(missed, ids[1], delivered, live);
    const retire = try release.encodeCompletion(a, idle_target, delivered);
    defer a.free(retire);
    try ordered.apply(a, &right, idle_target, .{ .term = 10, .index = 124 }, retire, false);

    const final_release = try ordered.DecisionPlan.collectCompletion(missed, ids[0], sealed_cancel, live);
    const last_ack = try final_release.encodeCompletion(a, target, sealed_cancel);
    defer a.free(last_ack);
    try ordered.apply(a, &left, target, .{ .term = 10, .index = 24 }, last_ack, false);
    // Exercise compact follower receipts and the uncollected missed-BEGIN
    // abort. Losing a purge reply must never resurrect a transaction.
    for ([_]tx.TxnId{ committed.id, outcome.id, missed }, 0..) |retiring, offset| {
        try std.testing.expect(!try left.cleanupTransactionMetadataIfEligible(retiring, 1000, 1000));
        const authority = try live.read(ids[0], retiring);
        const recipient = try live.read(ids[1], retiring);
        try std.testing.expectError(error.IncompleteDelivery, ordered.Purge.collect(retiring, ids[0], authority, 1000, live));
        try std.testing.expectError(error.IncompleteDelivery, ordered.Purge.collect(retiring, ids[1], recipient, recipient.timestamp, live));
        var invalid = Peer{ .expected = retiring, .sample = authority };
        invalid.sample.retired = 0;
        try std.testing.expectError(error.IncompleteDelivery, ordered.Purge.collect(retiring, ids[1], recipient, 1000, invalid));
        invalid.sample = authority;
        invalid.sample.groups[1] += 1;
        try std.testing.expectError(error.InvalidTimelineDecision, ordered.Purge.collect(retiring, ids[1], recipient, 1000, invalid));
        for ([_]usize{ 1, 0 }) |n| {
            const here = if (n == 1) recipient else authority;
            const destination = if (n == 1) idle_target else target;
            const sweep = ordered.DecisionPlan{ .purge = try ordered.Purge.collect(retiring, ids[n], here, 1000, live) };
            try std.testing.expectError(error.InvalidTimelineDecision, sweep.encode(a, destination, &here));
            try std.testing.expectError(error.IncompleteDelivery, sweep.encodeCompletion(a, destination, here));
            const retry = db_mod.types.BatchRequest{ .transaction = .{ .acknowledge_many = .{ .txn_id = retiring, .participants = &roster } } };
            var confirmation = Confirmation{ .latest = .{ .expected = retiring, .sample = here } };
            try std.testing.expectError(error.InvalidTimelineDecision, ordered.confirmReplay(a, destination.table, ids[n], retry, here, &sweep, &confirmation));
            try std.testing.expectError(error.InvalidTimelineDecision, sweep.purge.encode(a, destination, .{}));
            const encoded = try sweep.purge.encode(a, destination, here);
            defer a.free(encoded);
            const base: u64 = if (n == 1) 125 else 25;
            for (0..2) |_| try ordered.apply(a, live.stores[n], destination, .{ .term = 11, .index = base + offset }, encoded, false);
            try std.testing.expect((try live.read(ids[n], retiring)).phase == .absent);
        }
    }
}

pub fn rankedAggregation(comptime Owner: type) !void {
    try namedRelationWindows();
    try std.testing.checkAllAllocationFailures(std.testing.allocator, statsAllocationFailure, .{});
    try statsCancellation();
    try namedTextLists();
    try sparseOwners(Owner);
    try hybridOwners(Owner, false);
    try hybridOwners(Owner, true);
    for ([_]ParentReduction{ .none, .labels, .sum }) |mode| {
        try groupedParents(Owner, false, mode);
        try groupedParents(Owner, true, mode);
    }
    try groupedParents(Owner, true, .unit);
    try groupedParents(Owner, true, .all_units);
    try groupedParents(Owner, true, .overlap);
    try groupedParents(Owner, true, .split);
    try groupedParents(Owner, true, .unit_total);
    try groupedParents(Owner, true, .unit_numeric);
    try groupedParents(Owner, true, .unit_rows);
    try groupedParents(Owner, true, .unit_keys);
    try groupedParents(Owner, true, .unit_keys_total);
    try checkOwnerPair(Owner, false, false);
    try checkOwnerPair(Owner, true, false);
    try checkOwnerPair(Owner, false, true);
    try checkOwnerPair(Owner, true, true);
}

const WirePeer = struct {
    const http = @import("antfly_local_sources").common_http_http_common;
    const registry = @import("../storage/retained_read_registry.zig");
    const types = db_mod.types;
    const metadata = @import("../metadata/api.zig");
    const native = @import("antfly_local_sources").storage_statement_read_fence;
    const reads = @import("antfly_local_sources").api_table_read_source;
    const rpc = @import("retained_read_rpc.zig");
    const route = metadata.CatalogRouteFence{ .metadata_group_id = 1, .catalog_revision = 1, .table_id = 7, .topology_epoch = 5, .route = .{ .group_id = 34, .range_id = 34, .identity_namespace = .{ .table_id = 7, .shard_id = 34, .range_id = 34 } } };
    overtake_alignment: bool = false,
    publish_before_score: bool = false,
    revoke_at_delivery: bool = false,
    ranked_validations: usize = 0,
    pending_once: bool = false,
    pending_captures: usize = 0,
    temporal_probes: usize = 0,
    exact_folds: usize = 0,
    reject_pin: bool = false,
    decline_pin: bool = false,

    lose_pin_reply: bool = false,
    lose_alignment_reply: bool = false,
    db: *db_mod.DB,
    lifetime: *registry.Registry,
    held: ?db_mod.DB.StatementReadFence = null,

    fn capture(ptr: *anyopaque, _: std.mem.Allocator, _: metadata.CatalogRouteFence, _: u64, _: []const u8, _: types.ScanOptions, _: @import("../raft/read_gate.zig").ReadConsistency) !?reads.StatementReadFence {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.held = (try self.db.tryStatementReadFence()) orelse return null;
        return .{ .ptr = ptr, .vtable = &.{ .validate = validate, .capture_ranked = pin, .open = open, .release = release } };
    }
    fn validate(ptr: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        _ = try self.db.statementFenceSequence(&self.held.?);
    }
    fn open(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: []const u8, _: types.ScanOptions) !reads.RelationalReadView {
        return error.UnsupportedQueryRequest;
    }
    fn pin(ptr: *anyopaque, a: std.mem.Allocator, input: native.RankedInput) !native.RankedRead {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.reject_pin) return error.SchemaVersionChanged;
        if (self.pending_once and self.pending_captures != 0) return error.UnexpectedRecapture;
        var reader = try self.db.captureRankedReadAtFence(a, &self.held.?, input);
        if (self.pending_once) {
            self.pending_captures += 1;
            reader.projection_ready = false;
        }
        return reader;
    }
    fn release(ptr: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.held.?.release();
        self.held = null;
    }
    fn execute(ptr: *anyopaque, a: std.mem.Allocator, request: http.HttpRequest) !http.HttpResponse {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        var packet = try std.json.parseFromSlice(rpc.Request, a, request.body, .{});
        defer packet.deinit();
        if (packet.value.operation == .ranked_validate) self.ranked_validations += 1;
        const scope = registry.Scope{ .principal = @splat(1), .authorization_revision = if (self.revoke_at_delivery and packet.value.operation == .ranked_validate) 2 else 1, .table_id = 7, .group_id = 34, .topology_revision = 5, .schema_version = 0 };
        if (self.overtake_alignment and packet.value.operation == .ranked_align) {
            self.overtake_alignment = false;
            try std.testing.expect(self.held == null);
            self.db.executor.resumeWorker("text");
            try self.db.executor.waitForIndexes(self.db.core.nextDerivedSequence(), &.{"text"});
            // Publish another generation before the cold coordinator can
            // collect its reserved pair. Neither write needs a reader to exit.
            try self.db.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"superseded\",\"n\":900}" }}, .sync_level = .full_index });
        }
        if (self.publish_before_score and packet.value.operation == .ranked_search) {
            self.publish_before_score = false;
            // The coordinator has already scored its local rows. Publish a
            // series of remote replacements before the peer scores its rows.
            const Writer = struct {
                db: *db_mod.DB,
                failure: ?anyerror = null,

                fn run(w: *@This()) void {
                    var buf: [4096]u8 = undefined;
                    var padding: [2048]u8 = undefined;
                    @memset(&padding, 'p');
                    for (0..8) |i| {
                        const value = std.fmt.bufPrint(&buf, "{{\"body\":\"archive\",\"n\":{d},\"pad\":\"{s}\"}}", .{ 100 + i, &padding }) catch unreachable;
                        w.db.batch(.{ .writes = &.{.{ .key = "x", .value = value }}, .sync_level = .full_index }) catch |err| {
                            w.failure = err;
                            return;
                        };
                    }
                }
            };
            var writer = Writer{ .db = self.db };
            const thread = try std.Thread.spawn(.{}, Writer.run, .{&writer});
            thread.join();
            if (writer.failure) |err| return err;
        }
        if (self.decline_pin and packet.value.operation == .ranked_pin) {
            self.decline_pin = false;
            const headers = try a.alloc(http.Header, 1);
            errdefer a.free(headers);
            const name = try a.dupe(u8, metadata.catalog_route_fence_ack_header);
            errdefer a.free(name);
            const ack = try a.dupe(u8, metadata.catalog_route_fence_ack_value);
            errdefer a.free(ack);
            headers[0] = .{ .name = name, .value = ack };
            return .{ .status = 503, .body = try a.dupe(u8, "ReadUnavailable"), .headers = headers };
        }

        var bytes = try rpc.execute(a, .{ .registry = self.lifetime, .source = .{ .route_fence = route, .remote_statement_fences_safe = true, .ptr = self, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } } }, scope, "docs", packet.value);
        errdefer a.free(bytes);
        // Exercise the real request, scope and retained-owner checks before
        // simulating an accelerator that cannot serve this pinned version.
        if (self.pending_once and packet.value.operation == .ranked_temporal) {
            if (packet.value.temporal_shards) |body| {
                if (!std.mem.startsWith(u8, body, "{")) return error.UnexpectedTemporalMerge;
                self.exact_folds += 1;
            } else {
                self.temporal_probes += 1;
                const decline = try a.dupe(u8, "\"scan_stale_temporal_index\"");
                a.free(bytes);
                bytes = decline;
            }
        }
        if (self.lose_alignment_reply and packet.value.operation == .ranked_align) {
            self.lose_alignment_reply = false;
            // The remote owner has swapped the reservation. Losing the
            // response must retire that new reader without replaying the RPC.
            return error.ConnectionResetByPeer;
        }
        if (self.lose_pin_reply and packet.value.operation == .ranked_pin) {
            self.lose_pin_reply = false;
            return error.ConnectionResetByPeer;
        }
        const headers = try a.alloc(http.Header, 1);
        errdefer a.free(headers);
        const name = try a.dupe(u8, metadata.catalog_route_fence_ack_header);
        errdefer a.free(name);
        headers[0] = .{ .name = name, .value = try a.dupe(u8, metadata.catalog_route_fence_ack_value) };
        return .{ .status = 200, .body = bytes, .headers = headers };
    }

    fn source(self: *@This()) reads.TableReadSource {
        return .{ .remote_statement_fences_safe = true, .ptr = self, .vtable = &.{ .lookup = undefined, .scan = undefined, .query = undefined, .try_statement_read_fence_group_local_routed = capture } };
    }

    const routing = @import("table_router.zig");
    fn resolvePair(ptr: *anyopaque, a: std.mem.Allocator, ids: []const u64, policy: routing.RoutePolicy, budget: routing.RouteBudget) !?[]routing.GroupRoute {
        try budget.check();
        try std.testing.expectEqual(routing.RoutePolicy.prefer_leader, policy);
        try std.testing.expectEqualSlices(u64, &.{ 21, 34 }, ids);
        const routes = try a.alloc(routing.GroupRoute, 2);
        errdefer a.free(routes);
        routes[0] = .local;
        routes[1] = .{ .remote = .{ .node_id = 2, .base_uri = (try endpoint(ptr, a, 2, budget)).? } };
        return routes;
    }
    fn localNode(_: *anyopaque) u64 {
        return 1;
    }
    fn status(_: *anyopaque, _: u64) @import("../raft/host.zig").HostedReplicaStatus {
        return .active;
    }
    fn leader(_: *anyopaque, group: u64, _: routing.RouteBudget) ?u64 {
        return switch (group) {
            21 => 1,
            34 => 2,
            else => unreachable,
        };
    }
    fn endpoint(_: *anyopaque, a: std.mem.Allocator, node: u64, _: routing.RouteBudget) !?[]u8 {
        try std.testing.expectEqual(2, node);
        return try a.dupe(u8, "http://peer");
    }
};

fn checkOwnerPair(comptime Owner: type, reopen: bool, missing_projection: bool) !void {
    errdefer std.debug.print("ranked owner pair reopen={} missing_projection={}\n", .{ reopen, missing_projection });
    const alloc = std.testing.allocator;
    var left_path = try TestDirectory.init("ranked-cohort-left");
    defer left_path.cleanup();
    var right_path = try TestDirectory.init("ranked-cohort-right");
    defer right_path.cleanup();
    var left = try db_mod.DB.open(alloc, left_path.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    var left_open = true;
    defer if (left_open) left.close();
    var right = try db_mod.DB.open(alloc, right_path.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    var right_open = true;
    defer if (right_open) right.close();
    const mismatch = reopen and missing_projection;
    for ([_]*db_mod.DB{ &left, &right }) |db| {
        try db.setSchemaJson(alloc,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
        if (missing_projection and !mismatch and db == &left) continue;
        try db.addIndex(.{ .name = if (mismatch and db == &left) "alternate" else "counts", .kind = .algebraic, .config_json =
            \\{"version":1,"table":"docs","time_fields":[{"name":"at","path":"at","type":"timestamp"}],"materializations":[{"name":"h","op":"count","time":"at","bucket":"hour"}]}
        });
    }
    const Native = @import("antfly_local_sources").storage_statement_read_fence;
    const primary_routes = @import("table_reads.zig");
    // The missing-index case excludes the last hour and includes the exact
    // lower endpoint. Both owners must filter their original primary rows.
    const end_time = if (missing_projection) "2026-12-01T03:00:00Z" else "2026-12-02T00:00:00Z";
    const bounded_json = try std.mem.concat(alloc, u8, &.{
        \\{"limit":0,"count":true,"profile":true,"query":{"bool":{"filter":[{"field":"at","start":"2026-12-01T01:00:00Z","end":"
        ,
        end_time,
        \\","inclusive_start":true,"inclusive_end":false}]}},"aggregations":{"h":{"type":"date_histogram","field":"at","calendar_interval":"hour","min_doc_count":1}}}
        ,
    });
    defer alloc.free(bounded_json);
    var bounded = try query_api.parsePublicQueryRequest(alloc, null, "docs", bounded_json);
    defer bounded.deinit(alloc);
    // Follow the public HTTP planner through active-index selection before
    // testing admission. A schema with a default text index must still
    // select primary readers for this bounded hourly aggregation.
    const routing = @import("tables.zig");
    try routing.routeQueryRequestToActiveReadIndex(alloc, &.{
        .table_id = 7,
        .name = "docs",
        .schema_json = "{\"version\":0}",
        .indexes_json = routing.default_indexes_json,
        .placement_role = "data",
    }, &bounded.req);
    bounded.req.prepared_read_table_id = 7;
    bounded.req.response_table_name = "docs";
    try std.testing.expect(bounded.req.primary_text_index_name == null);
    try std.testing.expect(bounded.req.index_name == null);
    const hour_req = try primary_routes.rankedShardRequest(alloc, bounded.req) orelse return error.ExpectedTemporalReduction;
    // A newly allocated range has no identity summary yet. It must
    // participate in the same fenced cohort as populated siblings.
    {
        var fence = (try left.tryStatementReadFence()) orelse return error.Backpressured;
        var empty = blk: {
            defer fence.release();
            break :blk try left.captureRankedReadAtFence(alloc, &fence, .{ .table = "docs", .table_id = 7, .schema_version = null, .request = hour_req });
        };
        defer empty.deinit();
        try empty.checkPrimaryInterval();
        var rows = try empty.search(alloc, &.{});
        defer rows.deinit();
        try std.testing.expectEqual(0, rows.total_hits);
        try std.testing.expectEqual(0, rows.hits.len);
    }
    // Identical terms on shards with different document frequencies have
    // different shard-local BM25 scores, but the same global score.
    try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"archive\",\"n\":2,\"at\":\"2026-12-01T01:00:00Z\"}" }}, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{
        .{ .key = "x", .value = "{\"body\":\"archive\",\"n\":3,\"at\":\"2026-12-01T02:00:00Z\"}" },
        .{ .key = "y", .value = "{\"body\":\"archive\",\"n\":90,\"at\":\"2026-12-01T03:00:00Z\"}" },
        .{ .key = "z", .value = "{\"body\":\"other\",\"n\":91,\"at\":\"2026-12-01T01:00:00Z\"}" },
    }, .sync_level = .full_index });

    // This raises only the right-hand sequence. Local sequence numbers
    // are incomparable, even for an instantaneously captured statement.
    try right.batch(.{ .writes = &.{.{ .key = "w", .value = "{\"body\":\"other\",\"n\":92,\"at\":\"2026-12-01T02:00:00Z\"}" }}, .sync_level = .full_index });
    if (reopen) {
        try left.updateRange(.{ .start = "", .end = "m" });
        try right.updateRange(.{ .start = "m", .end = "" });
    }
    // An immutable root has no writer from which to borrow a reader.
    // Its durable primary and index must prove the same local frontier.
    if (reopen) {
        left.close();
        left_open = false;
        right.close();
        right_open = false;
        left = try db_mod.DB.open(alloc, left_path.path(), .{ .open_mode = .query_readonly });
        left_open = true;
        right = try db_mod.DB.open(alloc, right_path.path(), .{ .open_mode = .query_readonly });
        right_open = true;
    }
    const shard: db_mod.types.SearchRequest = .{
        .index_name = "text",
        .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
        .include_all_fields = true,
        .include_stored = true,
        .limit = 100,
        // Keep the restricted row out of statistics, ranking and metrics.
        .filter_doc_ids_positive = true,
        .filter_doc_ids = &.{ "a", "x", "y", "z", "w" },
        .exclude_doc_ids = &.{"y"},
        .aggregations_json = "",
    };
    var signal = std.atomic.Value(bool).init(false);
    var owned_req = shard;
    owned_req.cancellation = db_mod.types.CancellationToken.fromAtomic(&signal);
    // Four concurrent retained statements plus a transient preparation fence.
    var registry = try WirePeer.registry.Registry.init(alloc, std.testing.io, 42, 5, 5, 30 * std.time.ns_per_s);
    defer registry.deinit();
    var peer = WirePeer{ .lifetime = &registry, .db = &right };
    var local = WirePeer{ .lifetime = &registry, .db = &left, .reject_pin = true };
    var coordinator = @import("table_reads.zig").ProvisionedTableReadSource{
        .replica_root_dir = "",
        .catalog = .{ .ptr = &peer, .vtable = &.{ .admin_snapshot = undefined, .free_admin_snapshot = undefined } },
        .distributed_router = .{ .ptr = &peer, .vtable = &.{ .local_node_id = WirePeer.localNode, .local_status = WirePeer.status, .group_leader_node_id = WirePeer.leader, .node_base_uri = WirePeer.endpoint } },
        .read_safety_barrier = undefined,
        .local_read_source = local.source(),
        .distributed_executor = .{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = WirePeer.execute } },
    };
    if (!reopen) {
        local.reject_pin = false;
        try Owner.verifySingle(&coordinator, alloc, shard);
        local.reject_pin = true;
        try std.testing.expect(local.held == null and peer.held == null);
        for (registry.slots) |slot| try std.testing.expect(slot.entry == null);
        try left.updateRange(.{ .start = "", .end = "m" });
        try right.updateRange(.{ .start = "m", .end = "" });
    }
    // Fail after the remote pin has transferred to the cohort. Repeated
    // failures must release all owner slots and both acquisition fences.
    for (0..6) |_| {
        try std.testing.expectError(error.SchemaVersionChanged, Owner.acquire(&coordinator, alloc, shard, true));
        try std.testing.expect(local.held == null and peer.held == null);
    }
    local.reject_pin = false;
    // The owner accepted the pin, but the coordinator never received its
    // evidence. Every resource must still be closed, in either route order.
    for ([_]bool{ true, false }) |remote_first| {
        peer.decline_pin = true;
        try std.testing.expectError(error.ReadUnavailable, Owner.acquire(&coordinator, alloc, shard, remote_first));
        try std.testing.expect(!peer.decline_pin and local.held == null and peer.held == null);
        for (registry.slots) |slot| try std.testing.expect(slot.entry == null);

        peer.lose_pin_reply = true;
        try std.testing.expectError(error.ConnectionResetByPeer, Owner.acquire(&coordinator, alloc, shard, remote_first));
        try std.testing.expect(!peer.lose_pin_reply and local.held == null and peer.held == null);
        for (registry.slots) |slot| try std.testing.expect(slot.entry == null);
    }
    const Deny = struct {
        fn rank(_: *const anyopaque, ordinal: u32) u64 {
            return ordinal;
        }
        fn allows(_: *anyopaque, _: []const u8) !bool {
            return false;
        }
    };
    var guarded = shard;
    guarded.native_key_predicate = .{ .ptr = &local, .allows = Deny.allows };
    try std.testing.expectError(error.UnsupportedQueryRequest, Owner.acquire(&coordinator, alloc, guarded, true));
    guarded.native_key_predicate = null;
    guarded.native_text_tie_rank = .{ .ptr = &local, .rank = Deny.rank };
    try std.testing.expectError(error.UnsupportedQueryRequest, Owner.acquire(&coordinator, alloc, guarded, true));
    try std.testing.expect(local.held == null and peer.held == null);
    for ([_]bool{ true, false }) |include| {
        var narrow = shard;
        narrow.include_all_fields = false;
        narrow.include_stored = include;
        narrow.fields = if (include) &.{"n"} else &.{};
        try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, alloc, narrow);
        // The second result comes from the remote pin. Exercise the same
        // delivery, revocation and release checks with an ordered prefix.
        var ordered_page = narrow;
        ordered_page.order_by = &.{.{ .field = "_id" }};
        ordered_page.response_live_read = true;
        ordered_page.offset = 1;
        ordered_page.limit = 1;
        try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, alloc, ordered_page);
        var reduced = narrow;
        reduced.aggregations_json =
            \\{"total":{"type":"sum","field":"n"}}
        ;
        reduced.offset = 1;
        reduced.limit = 1;
        try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, alloc, reduced);
        if (include) {
            var parsed = try query_api.parsePublicQueryRequest(alloc, null, "docs",
                \\{"fields":["n"],"select":{"label":{"field":"body"}}}
            );
            defer parsed.deinit(alloc);
            try std.testing.expect(parsed.req.field_projection_json.len > 0);
            for ([_]db_mod.types.SearchRequest{ narrow, reduced }) |base| {
                var selected = base;
                selected.field_projection_json = parsed.req.field_projection_json;
                selected.field_projection_plan = parsed.req.field_projection_plan;
                try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, alloc, selected);
            }
        }
        var view = try Owner.acquire(&coordinator, alloc, narrow, false);
        defer view.deinit();
        var meta_fields = query_api.QueryResponseMeta{};
        defer meta_fields.deinit(alloc);
        var hits = try @import("table_reads.zig").executeRankedCohort(alloc, &.{ 21, 34 }, narrow, &view, &meta_fields);
        defer hits.deinit();
        try std.testing.expectEqual(2, hits.hits.len);
        for (hits.hits) |hit| {
            if (!include) {
                try std.testing.expect(hit.stored_data == null and hit.source_value == null and hit.column_source == null);
                continue;
            }
            var doc = try std.json.parseFromSlice(std.json.Value, alloc, hit.stored_data orelse return error.MissingProjection, .{});
            defer doc.deinit();
            try std.testing.expectEqual(1, doc.value.object.count());
            const n = doc.value.object.get("n") orelse return error.MissingProjection;
            try std.testing.expectEqual(@as(i64, if (std.mem.eql(u8, hit.id, "x")) 3 else 2), n.integer);
        }
    }
    if (!reopen and !missing_projection) {
        // Admission sees a lagging accelerator on one owner. A second
        // capture would lose a usable statement during replacement.
        const original = coordinator.distributed_router.?.vtable;
        var bulk = original.*;
        bulk.resolve_group_routes = WirePeer.resolvePair;
        coordinator.distributed_router.?.vtable = &bulk;
        defer coordinator.distributed_router.?.vtable = original;
        peer.pending_once = true;
        defer peer.pending_once = false;
        var view = try Owner.admitHistogram(&coordinator, alloc, hour_req);
        defer view.deinit();
        try std.testing.expectEqual(1, peer.pending_captures);
        try std.testing.expect(view.readers[0].proof.projection_ready == true);
        try std.testing.expect(view.readers[1].proof.projection_ready == false);
        var meta = query_api.QueryResponseMeta{};
        defer meta.deinit(alloc);
        var page = try primary_routes.executeRankedCohort(alloc, &.{ 21, 34 }, bounded.req, &view, &meta);
        defer page.deinit();
        try std.testing.expectEqual(5, page.total_hits);
        try std.testing.expectEqualStrings("scan_stale_temporal_index", meta.aggregation_execution.?);
        try std.testing.expectEqual(1, peer.temporal_probes);
        try std.testing.expectEqual(1, peer.exact_folds);
        const bins = meta.aggregation_results[0].buckets;
        try std.testing.expectEqual(3, bins.len);
        for (bins, [_]i64{ 2, 2, 1 }) |bin, expected| try std.testing.expectEqual(expected, bin.count);
        peer.revoke_at_delivery = true;
        defer peer.revoke_at_delivery = false;
        var denied = query_api.QueryResponseMeta{};
        defer denied.deinit(alloc);
        try std.testing.expectError(error.RetainedReadScopeChanged, primary_routes.executeRankedCohort(alloc, &.{ 21, 34 }, bounded.req, &view, &denied));
        try std.testing.expectEqual(0, denied.shard_reads.len);
        try std.testing.expectEqual(0, denied.aggregation_results.len);
    }
    // Capture both owners before either write. A zero-list aggregation
    // must retain scoped rows even after deletion and replacement.
    var unranked = shard;
    unranked.full_text = null;
    unranked.index_name = null;
    unranked.limit = 0;
    unranked.count_only = true;
    unranked.profile = true;
    unranked.aggregations_json =
        \\{"total":{"type":"sum","field":"n"},"hours":{"type":"date_histogram","field":"at","calendar_interval":"hour","min_doc_count":1}}
    ;
    const primary_request = try primary_routes.rankedShardRequest(alloc, unranked) orelse return error.ExpectedPrimaryReduction;
    var primary = try Owner.acquire(&coordinator, alloc, primary_request, false);
    var primary_live = true;
    defer if (primary_live) primary.deinit();
    // The key scope removes y. The positive range removes w, and the
    // structured exclusion removes z. Only a and x may reach the reducer.
    var filtered = unranked;
    filtered.filter_text = .{ .numeric_range = .{ .field = "n", .max = 92 } };
    filtered.exclusion_query_json =
        \\{"numeric_range":{"field":"n","min":91,"max":92}}
    ;
    const filtered_req = try primary_routes.rankedShardRequest(alloc, filtered) orelse return error.ExpectedScopedReduction;
    var scoped_rows = try Owner.acquire(&coordinator, alloc, filtered_req, true);
    var scoped_live = true;
    defer if (scoped_live) scoped_rows.deinit();
    // Fold on the remote owner. Reopening a live primary here would lose
    // two cells after the writes below.
    var pinned_hours = Owner.Statement{ .pins = try Owner.acquire(&coordinator, alloc, hour_req, true), .direct = {} };
    var hours_live = true;
    defer if (hours_live) pinned_hours.deinit();
    var mixed = Owner.Statement{ .pins = try Owner.acquire(&coordinator, alloc, shard, false), .direct = {} };
    defer mixed.deinit();
    try std.testing.expect(peer.held == null);
    const retained = blk: {
        var fence = (try right.tryStatementReadFence()) orelse return error.Backpressured;
        defer fence.release();
        var input = Native.RankedInput{ .table = "docs", .table_id = 7, .schema_version = 999, .request = owned_req };
        try std.testing.expectError(error.SchemaVersionChanged, right.captureRankedReadAtFence(alloc, &fence, input));
        input.schema_version = null;
        input.request.prepared_read_table_id = 8;
        try std.testing.expectError(error.CatalogGenerationChanged, right.captureRankedReadAtFence(alloc, &fence, input));
        input.request.prepared_read_table_id = input.table_id;
        break :blk try right.captureRankedReadAtFence(alloc, &fence, input);
    };
    defer retained.deinit();
    const ids = [_]u64{ 21, 34 };
    var first: Group = .{ .db = &left, .request = &shard, .group_id = ids[0], .table_id = 7, .topology_epoch = 5 };
    var second: Group = .{ .db = &right, .request = &shard, .group_id = ids[1], .table_id = 7, .topology_epoch = 5 };
    var ranked = try sc.acquireRouted(db_mod.DB.RankedStatement, alloc, &.{ first.participant(), second.participant() }, &ids, .{
        .table_id = 7,
        .topology_epoch = 5,
    });
    defer ranked.deinit();
    try std.testing.expect(first.held == null and second.held == null);

    if (!reopen) {
        // Both writes and replay finish before statistics, scoring, hydration
        // or aggregation. Only the two old rows are valid for this statement.
        try left.batch(.{ .deletes = &.{"a"}, .sync_level = .full_index });
        try right.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive archive\",\"n\":80}" }}, .sync_level = .full_index });
        // The retained image remains readable, but cannot establish a new
        // overlapping physical cut across the intervening primary write.
        try std.testing.expectError(error.Backpressured, retained.checkPrimaryInterval());
    }
    {
        var totals = query_api.QueryResponseMeta{};
        defer totals.deinit(alloc);
        var reduced = try primary_routes.executeRankedCohort(alloc, &.{ 21, 34 }, unranked, &primary, &totals);
        defer reduced.deinit();
        try std.testing.expectEqual(4, reduced.total_hits);
        try std.testing.expectEqual(0, reduced.hits.len);
        try std.testing.expectEqualStrings("188", totals.aggregation_results[0].value_json.?);
        const hours = totals.aggregation_results[1].buckets;
        try std.testing.expectEqual(2, hours.len);
        try std.testing.expectEqualStrings("\"2026-12-01T01:00:00Z\"", hours[0].key_json);
        try std.testing.expectEqualStrings("\"2026-12-01T02:00:00Z\"", hours[1].key_json);
        for (hours) |hour| try std.testing.expectEqual(2, hour.count);
        peer.revoke_at_delivery = true;
        defer peer.revoke_at_delivery = false;
        var denied = query_api.QueryResponseMeta{};
        defer denied.deinit(alloc);
        const checks = peer.ranked_validations;
        try std.testing.expectError(error.RetainedReadScopeChanged, primary_routes.executeRankedCohort(alloc, &.{ 21, 34 }, unranked, &primary, &denied));
        try std.testing.expectEqual(checks + 1, peer.ranked_validations);
        try std.testing.expectEqual(0, denied.shard_reads.len);
        try std.testing.expectEqual(0, denied.aggregation_results.len);
    }
    primary.deinit();
    primary_live = false;
    for (0..2) |_| {
        var meta = query_api.QueryResponseMeta{};
        defer meta.deinit(alloc);
        var page = try primary_routes.executeRankedCohort(alloc, &.{ 34, 21 }, filtered, &scoped_rows, &meta);
        defer page.deinit();
        try std.testing.expectEqual(2, page.total_hits);
        try std.testing.expectEqual(0, page.hits.len);
        try std.testing.expectEqualStrings("5", meta.aggregation_results[0].value_json.?);
        try std.testing.expectEqual(2, meta.aggregation_results[1].buckets.len);
        try std.testing.expectEqual(2, meta.shard_reads.len);
    }
    scoped_rows.deinit();
    scoped_live = false;
    {
        var meta = query_api.QueryResponseMeta{};
        defer meta.deinit(alloc);
        var page = try primary_routes.executeRankedCohort(alloc, &.{ 34, 21 }, bounded.req, &pinned_hours.pins, &meta);
        defer page.deinit();
        try std.testing.expectEqual(@as(u32, if (missing_projection) 4 else 5), page.total_hits);
        try std.testing.expectEqual(0, page.hits.len);
        try std.testing.expectEqual(2, meta.shard_reads.len);
        try std.testing.expectEqualStrings(if (mismatch) "scan_temporal_schema_changed" else if (missing_projection) "scan_missing_temporal_index" else "materialized_temporal", meta.aggregation_execution.?);
        const cells = meta.aggregation_results[0].buckets;
        const counts = [_]i64{ 2, 2, 1 };
        const keys = [_][]const u8{ "\"2026-12-01T01:00:00Z\"", "\"2026-12-01T02:00:00Z\"", "\"2026-12-01T03:00:00Z\"" };
        try std.testing.expectEqual(@as(usize, if (missing_projection) 2 else 3), cells.len);
        for (cells, counts[0..cells.len], keys[0..cells.len]) |cell, n, h| {
            try std.testing.expectEqualStrings(h, cell.key_json);
            try std.testing.expectEqual(n, cell.count);
        }
    }
    // The public encoder has the final authority check. Even an exact
    // fallback composed of per-owner subreductions must use it just once.
    try Owner.verifyHistogramHandoff(&coordinator, alloc, bounded.req, &pinned_hours, &peer.ranked_validations);
    pinned_hours.deinit();
    hours_live = false;
    const right_stats = try (try ranked.reader(ids[1])).textStats(alloc);
    defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(alloc, right_stats);
    try std.testing.expectEqual(1, right_stats.len);
    try std.testing.expectEqual(3, right_stats[0].global_doc_count);
    try std.testing.expectEqual(1, right_stats[0].term_doc_freqs.len);
    try std.testing.expectEqual(1, right_stats[0].term_doc_freqs[0].doc_freq);
    var observed = query_api.QueryResponseMeta{};
    defer observed.deinit(alloc);
    const routes = @import("table_reads.zig");
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(alloc, &ids, shard, &mixed.pins, &observed, 1));
    try std.testing.expectEqual(0, observed.shard_reads.len);
    var wire_page = try routes.executeRankedCohortBounded(alloc, &ids, shard, &mixed.pins, &observed, 2);
    defer wire_page.deinit();
    try std.testing.expectEqual(2, wire_page.hits.len);
    try std.testing.expectEqual(2, observed.shard_reads.len);
    try std.testing.expectApproxEqAbs(wire_page.hits[0].score.?, wire_page.hits[1].score.?, 0.00001);
    for (wire_page.hits) |hit| {
        try std.testing.expect(std.mem.eql(u8, hit.id, "a") or std.mem.eql(u8, hit.id, "x"));
        if (std.mem.eql(u8, hit.id, "x")) {
            var doc = try std.json.parseFromSlice(std.json.Value, alloc, hit.stored_data.?, .{});
            defer doc.deinit();
            try std.testing.expectEqual(3, doc.value.object.get("n").?.integer);
        }
    }
    // The remote owner has published newer rows since this cut. The
    // background must still see x at the original revision and exclude y.
    {
        var scoped_bg = shard;
        scoped_bg.aggregations_json =
            \\{"all":{"type":"significant_terms","field":"body"},"matching":{"type":"significant_terms","field":"body","background_filter":{"match":{"body":"archive"}}}}
        ;
        var stats_meta = query_api.QueryResponseMeta{};
        defer stats_meta.deinit(alloc);
        var with_stats = try routes.executeRankedCohortBounded(alloc, &ids, scoped_bg, &mixed.pins, &stats_meta, 2);
        defer with_stats.deinit();
        try std.testing.expectEqual(2, stats_meta.aggregation_results.len);
        for (stats_meta.aggregation_results) |metric| {
            const metadata = try std.json.parseFromSlice(std.json.Value, alloc, metric.metadata_json.?, .{});
            defer metadata.deinit();
            const all_docs = std.mem.eql(u8, metric.name, "all");
            try std.testing.expectEqual(@as(i64, if (all_docs) 4 else 2), metadata.value.object.get("bg_doc_count").?.integer);
            try std.testing.expectEqual(1, metric.buckets.len);
            try std.testing.expectEqual(@as(?i64, 2), metric.buckets[0].bg_count);
        }
    }
    {
        var nested_request = shard;
        nested_request.aggregations_json =
            \\{"first":{"type":"terms","field":"body","sub_aggregations":{"sig":{"type":"significant_terms","field":"body"}}},"second":{"type":"terms","field":"body","sub_aggregations":{"sig":{"type":"significant_terms","field":"body","background_filter":{"match":{"body":"archive"}}}}}}
        ;
        var nested_meta = query_api.QueryResponseMeta{};
        defer nested_meta.deinit(alloc);
        var nested_result = try routes.executeRankedCohortBounded(alloc, &ids, nested_request, &mixed.pins, &nested_meta, 2);
        defer nested_result.deinit();
        try std.testing.expectEqual(2, nested_meta.aggregation_results.len);
        for (nested_meta.aggregation_results) |parent| {
            try std.testing.expectEqual(1, parent.buckets.len);
            try std.testing.expectEqual(1, parent.buckets[0].aggregations.len);
            const child = parent.buckets[0].aggregations[0];
            try std.testing.expectEqualStrings("sig", child.name);
            const parsed_bg = try std.json.parseFromSlice(std.json.Value, alloc, child.metadata_json.?, .{});
            defer parsed_bg.deinit();
            try std.testing.expectEqual(@as(i64, if (std.mem.eql(u8, parent.name, "first")) 4 else 2), parsed_bg.value.object.get("bg_doc_count").?.integer);
        }
    }
    // Both owners have changed since capture. Neither post-processing nor
    // a failed scoring stage may reopen storage to obtain candidate bodies.
    try Owner.verifyScoringWindow(&coordinator, alloc, shard, &mixed);
    try std.testing.expectError(error.CatalogGenerationChanged, mixed.pins.reader(ids[1]));
    const held_stats = try retained.componentStats(alloc, 0);
    defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(alloc, held_stats);
    try std.testing.expectEqual(1, held_stats.len);
    try std.testing.expectEqual(3, held_stats[0].global_doc_count);
    try std.testing.expectEqual(1, held_stats[0].term_doc_freqs[0].doc_freq);
    var held_page = try retained.search(alloc, &.{held_stats});
    defer held_page.deinit();
    try std.testing.expectEqual(1, held_page.hits.len);
    try std.testing.expectEqualStrings("x", held_page.hits[0].id);
    signal.store(true, .release);
    try std.testing.expectError(error.Cancelled, retained.search(alloc, &.{held_stats}));
    var req = shard;
    req.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    // Reject the second candidate before exposing partial metrics or
    // observations. The very same pinned readers must remain usable.
    var rejected: query_api.QueryResponseMeta = .{};
    defer rejected.deinit(alloc);
    for ([_][]const u64{ ids[0..1], &.{ ids[0], ids[0] }, &.{ ids[1], ids[0] } }) |changed| {
        try std.testing.expectError(error.CatalogGenerationChanged, @import("table_reads.zig").executeRankedCohort(alloc, changed, req, &ranked, &rejected));
    }
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, @import("table_reads.zig").executeRankedCohortBounded(alloc, &ids, req, &ranked, &rejected, 1));
    try std.testing.expectEqual(0, rejected.shard_reads.len);
    try std.testing.expectEqual(0, rejected.aggregation_results.len);
    var meta: query_api.QueryResponseMeta = .{};
    defer meta.deinit(alloc);
    var result = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &meta);
    defer result.deinit();
    try std.testing.expectEqual(2, meta.shard_reads.len);
    try std.testing.expectEqualStrings("{\"type\":\"full_text\",\"field\":\"body\"}", result.read_projection orelse return error.MissingReadProjection);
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
    req.fields = &.{"body"};
    req.include_all_fields = false;
    var page = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &page_meta);
    defer page.deinit();
    try std.testing.expectEqual(1, page.hits.len);
    try std.testing.expectEqualStrings(b.id, page.hits[0].id);
    const projected = try std.json.parseFromSlice(std.json.Value, alloc, page.hits[0].stored_data.?, .{});
    defer projected.deinit();
    try std.testing.expectEqualStrings("archive", projected.value.object.get("body").?.string);
    try std.testing.expect(!projected.value.object.contains("n"));
    var count_meta: query_api.QueryResponseMeta = .{};
    defer count_meta.deinit(alloc);
    req.count_only = true;
    req.limit = 0;
    req.offset = 0;
    req.include_stored = false;
    var count = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &count_meta);
    defer count.deinit();
    try std.testing.expectEqual(0, count.hits.len);
    try std.testing.expectEqual(2, count.total_hits);
    try std.testing.expectEqual(1, count_meta.aggregation_results.len);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, count_meta.aggregation_results[0].value_json.?));
    try std.testing.expectEqual(1, page_meta.aggregation_results.len);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, page_meta.aggregation_results[0].value_json.?));
    try std.testing.expectEqual(1, meta.aggregation_results.len);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, meta.aggregation_results[0].value_json.?));

    // The two sources reuse ordinal numbers. The deleted left row must
    // still participate, and the right owner's excluded match must not.
    req.aggregations_json =
        \\{"all":{"type":"significant_terms","field":"body"},"matching":{"type":"significant_terms","field":"body","background_filter":{"match":{"body":"archive"}}}}
    ;
    var background_meta: query_api.QueryResponseMeta = .{};
    defer background_meta.deinit(alloc);
    var background = try @import("table_reads.zig").executeRankedCohort(alloc, &ids, req, &ranked, &background_meta);
    defer background.deinit();
    try std.testing.expectEqual(0, background.hits.len);
    try std.testing.expectEqual(2, background_meta.aggregation_results.len);
    for (background_meta.aggregation_results) |metric| {
        const all = std.mem.eql(u8, metric.name, "all");
        const metadata = try std.json.parseFromSlice(std.json.Value, alloc, metric.metadata_json.?, .{});
        defer metadata.deinit();
        try std.testing.expectEqual(@as(i64, 2), metadata.value.object.get("fg_doc_count").?.integer);
        try std.testing.expectEqual(@as(i64, if (all) 4 else 2), metadata.value.object.get("bg_doc_count").?.integer);
        try std.testing.expectEqual(1, metric.buckets.len);
        try std.testing.expectEqual(@as(?i64, 2), metric.buckets[0].bg_count);
        try std.testing.expectEqual(@as(?f64, if (all) 1 else 0), metric.buckets[0].score);
    }

    if (!reopen) {
        // The old peer row has n=80. The writer reaches n=107 while
        // both statements are still live. A fresh cut must see its final row.
        var reduce = shard;
        reduce.aggregations_json =
            \\{"total":{"type":"sum","field":"n"}}
        ;
        peer.publish_before_score = true;
        for ([_]i64{ 80, 107 }) |expected| {
            var cut = try Owner.acquire(&coordinator, alloc, shard, false);
            defer cut.deinit();
            var budget = @import("antfly_local_sources").sql_memory_budget{ .backing = alloc, .limit = 64 << 20 };
            const scratch = budget.allocator();
            {
                var info = query_api.QueryResponseMeta{};
                defer info.deinit(scratch);
                var rows = try routes.executeRankedCohort(scratch, &ids, reduce, &cut, &info);
                defer rows.deinit();
                try std.testing.expect(!peer.publish_before_score);
                try std.testing.expectEqual(1, rows.hits.len);
                try std.testing.expectEqualStrings("x", rows.hits[0].id);
                const row = try std.json.parseFromSlice(std.json.Value, scratch, rows.hits[0].stored_data.?, .{});
                defer row.deinit();
                try std.testing.expectEqual(expected, row.value.object.get("n").?.integer);
                try std.testing.expectEqual(1, info.aggregation_results.len);
                try std.testing.expectEqual(@as(f64, @floatFromInt(expected)), try std.fmt.parseFloat(f64, info.aggregation_results[0].value_json.?));
            }
            try std.testing.expectEqual(0, budget.live);
            try std.testing.expect(budget.peak > 0 and budget.peak <= budget.limit);
        }

        try left.updateRange(.{ .start = "", .end = "" });
        // Model overlapping range placement during replacement. An owner
        // must never resolve a duplicate key by score or arrival order.
        try left.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive\",\"n\":12}" }}, .sync_level = .full_index });
        var overlap = try Owner.acquire(&coordinator, alloc, shard, false);
        defer overlap.deinit();
        var ambiguous = query_api.QueryResponseMeta{};
        defer ambiguous.deinit(alloc);
        try std.testing.expectError(error.CatalogGenerationChanged, routes.executeRankedCohort(alloc, &ids, shard, &overlap, &ambiguous));
        try std.testing.expectEqual(0, ambiguous.shard_reads.len);
        // Both owners still have the physical row. Narrowing the donor's
        // range must remove it from statistics and scoring on a fresh cut.
        try left.updateRange(.{ .start = "", .end = "x" });
        try right.updateRange(.{ .start = "x", .end = "" });
        if (!missing_projection) {
            // The right owner still physically stores w at 02:00, below
            // its new lower bound. Only y and z have timestamps in range.
            // A range digest alone cannot qualify whole-store cells.
            var narrowed = try Owner.acquire(&coordinator, alloc, hour_req, false);
            defer narrowed.deinit();
            var counts = query_api.QueryResponseMeta{};
            defer counts.deinit(alloc);
            var bins = try routes.executeRankedCohort(alloc, &ids, bounded.req, &narrowed, &counts);
            defer bins.deinit();
            try std.testing.expectEqual(2, bins.total_hits);
            const hours = counts.aggregation_results[0].buckets;
            try std.testing.expectEqual(2, hours.len);
            try std.testing.expectEqualStrings("\"2026-12-01T01:00:00Z\"", hours[0].key_json);
            try std.testing.expectEqualStrings("\"2026-12-01T03:00:00Z\"", hours[1].key_json);
        }
        // A reader acquired before the split still sees both copies.
        try std.testing.expectError(error.CatalogGenerationChanged, routes.executeRankedCohort(alloc, &ids, shard, &overlap, &ambiguous));
        var split = try Owner.acquire(&coordinator, alloc, shard, false);
        defer split.deinit();
        var after = query_api.QueryResponseMeta{};
        defer after.deinit(alloc);
        var moved = try routes.executeRankedCohort(alloc, &ids, reduce, &split, &after);
        defer moved.deinit();
        try std.testing.expectEqual(1, moved.total_hits);
        try std.testing.expectEqual(1, moved.hits.len);
        try std.testing.expectEqualStrings("x", moved.hits[0].id);
        try std.testing.expectEqual(@as(f64, 107), try std.fmt.parseFloat(f64, after.aggregation_results[0].value_json.?));
    }
    if (!reopen) {
        var reduce = shard;
        reduce.aggregations_json =
            \\{"total":{"type":"sum","field":"n"}}
        ;
        try std.testing.expect(!routes.permitsPublishedCut(shard, .read_index));
        var published = shard;
        published.read_mode = .published;
        try std.testing.expect(routes.permitsPublishedCut(published, .read_index));
        try std.testing.expect(routes.permitsPublishedCut(shard, .stale));
        var barrier = published;
        barrier.read_mode = .at_least;
        barrier.minimum_revision = 2;
        try std.testing.expect(!routes.permitsPublishedCut(barrier, .stale));
        barrier.minimum_revision = null;
        barrier.minimum_shard_revisions = &.{.{ .group_id = 1, .read_revision = 2 }};
        try std.testing.expect(routes.permitsPublishedCut(barrier, .read_index));
        {
            // Only a live statement can reuse the earlier physical cut.
            var previous = try Owner.acquire(&coordinator, alloc, published, false);
            defer previous.deinit();
            try std.testing.expect(try right.executor.pauseWorker("text"));
            var armed = false;
            defer if (!armed or peer.overtake_alignment) right.executor.resumeWorker("text");
            try right.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive\",\"n\":108}" }}, .sync_level = .write });
            // Isolate the intended text lag from unrelated in-flight
            // algebraic replay competing for the acquisition fence.
            try right.executor.waitForIndexes(right.core.nextDerivedSequence(), &.{"counts"});
            try std.testing.expectError(error.IndexRebuilding, Owner.acquire(&coordinator, alloc, shard, false));
            try std.testing.expectError(error.IndexRebuilding, Owner.acquire(&coordinator, alloc, published, false));
            {
                var info = query_api.QueryResponseMeta{};
                defer info.deinit(alloc);
                var rows = try routes.executeRankedCohort(alloc, &ids, reduce, &previous, &info);
                defer rows.deinit();
                try std.testing.expectEqual(1, rows.hits.len);
                try std.testing.expectEqualStrings("x", rows.hits[0].id);
                try std.testing.expectEqual(@as(f64, 107), try std.fmt.parseFloat(f64, info.aggregation_results[0].value_json.?));
                try std.testing.expectEqual(info.shard_reads[1].read_revision, info.shard_reads[1].target_revision);
                peer.revoke_at_delivery = true;
                defer peer.revoke_at_delivery = false;
                try std.testing.expectError(error.RetainedReadScopeChanged, previous.readers[1].value.owner.remote.validateCurrent());
            }
            // A newer donor cannot join the lagging receiver on this cut.
            try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"archive\",\"n\":10}" }}, .sync_level = .full_index });
            try std.testing.expectError(error.IndexRebuilding, Owner.acquire(&coordinator, alloc, shard, false));

            // No routing history. Resume the peer only after releasing
            // all fences, then overtake the original target before polling.
            armed = true;
            peer.overtake_alignment = true;
            var aligned = try Owner.acquireWithBudget(&coordinator, alloc, published, false, .init(null));
            defer aligned.deinit();
            try std.testing.expect(!peer.overtake_alignment);
            var proof = query_api.QueryResponseMeta{};
            defer proof.deinit(alloc);
            var recovered = try routes.executeRankedCohort(alloc, &ids, reduce, &aligned, &proof);
            defer recovered.deinit();
            try std.testing.expectEqual(2, recovered.total_hits);
            try std.testing.expectEqual(@as(f64, 118), try std.fmt.parseFloat(f64, proof.aggregation_results[0].value_json.?));
            try std.testing.expectEqual(2, proof.shard_reads.len);
        }
        try right.executor.waitForIndexes(right.core.nextDerivedSequence(), &.{"text"});
        {
            var before: usize = 0;
            for (registry.slots) |slot| before += @intFromBool(slot.entry != null);
            try std.testing.expect(try right.executor.pauseWorker("text"));
            var armed = false;
            defer if (!armed or peer.overtake_alignment) right.executor.resumeWorker("text");
            try right.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive\",\"n\":109}" }}, .sync_level = .write });
            try right.executor.waitForIndexes(right.core.nextDerivedSequence(), &.{"counts"});
            armed = true;
            peer.overtake_alignment = true;
            peer.lose_alignment_reply = true;
            try std.testing.expectError(error.ConnectionResetByPeer, Owner.acquireWithBudget(&coordinator, alloc, published, false, .init(null)));
            try std.testing.expect(!peer.overtake_alignment and !peer.lose_alignment_reply);
            try std.testing.expect(local.held == null and peer.held == null);
            var after: usize = 0;
            for (registry.slots) |slot| after += @intFromBool(slot.entry != null);
            try std.testing.expectEqual(before, after);
        }
        try right.batch(.{ .writes = &.{.{ .key = "x", .value = "{\"body\":\"archive\",\"n\":108}" }}, .sync_level = .full_index });
        var advanced = try Owner.acquire(&coordinator, alloc, shard, false);
        defer advanced.deinit();
        var current = query_api.QueryResponseMeta{};
        defer current.deinit(alloc);
        var fresh = try routes.executeRankedCohort(alloc, &ids, reduce, &advanced, &current);
        defer fresh.deinit();
        try std.testing.expectEqual(2, fresh.hits.len);
        try std.testing.expectEqual(@as(f64, 118), try std.fmt.parseFloat(f64, current.aggregation_results[0].value_json.?));
        for (current.shard_reads) |observation| try std.testing.expectEqual(observation.read_revision, observation.target_revision);

        // Measure the full reduction domain and returned window separately.
        // The remote writer publishes eight replacements during scoring.
        var batch_arena = std.heap.ArenaAllocator.init(alloc);
        defer batch_arena.deinit();
        const batch_alloc = batch_arena.allocator();
        var writes: [128]db_mod.types.BatchWrite = undefined;
        var padding: [2048]u8 = undefined;
        @memset(&padding, 'p');
        const value = try std.fmt.allocPrint(batch_alloc, "{{\"body\":\"archive\",\"n\":1,\"pad\":\"{s}\"}}", .{&padding});
        for (&writes, 0..) |*write, i| write.* = .{ .key = try std.fmt.allocPrint(batch_alloc, "z-{d}", .{i}), .value = value };
        try right.batch(.{ .writes = &writes, .sync_level = .full_index });
        var collection = shard;
        collection.filter_doc_ids_positive = false;
        collection.filter_doc_ids = &.{};
        collection.limit = 256;
        var window = collection;
        window.limit = 5;
        window.aggregations_json = reduce.aggregations_json;
        const Budget = @import("antfly_local_sources").sql_memory_budget;
        peer.publish_before_score = true;
        for ([_]f64{ 246, 245 }) |sum| {
            var cut = try Owner.acquire(&coordinator, alloc, collection, false);
            defer cut.deinit();
            var workspace = Budget{ .backing = alloc, .limit = 64 << 20 };
            var response = Budget{ .backing = alloc, .limit = 1 << 20 };
            const scratch = workspace.allocator();
            {
                var info = query_api.QueryResponseMeta{};
                defer info.deinit(scratch);
                var rows = try routes.executeRankedCohort(scratch, &ids, window, &cut, &info);
                defer rows.deinit();
                try std.testing.expect(!peer.publish_before_score);
                try std.testing.expectEqual(130, rows.total_hits);
                try std.testing.expectEqual(5, rows.hits.len);
                try std.testing.expectEqual(sum, try std.fmt.parseFloat(f64, info.aggregation_results[0].value_json.?));
                var reply = try query_api.encodeQueryResponses(response.allocator(), "docs", window, info, rows);
                defer reply.deinit(response.allocator());
                try std.testing.expect(reply.json.len > 0);
                try std.testing.expect(workspace.peak >= 128 * 2048);
                if (@import("antfly_platform").env.getenv("ANTFLY_RUN_PROFILE_BENCH_TESTS") != null)
                    std.debug.print("ranked rows=130 page=5 sum={d} workspace_peak={d} workspace_live={d} response_peak={d} response_bytes={d}\n", .{ sum, workspace.peak, workspace.live, response.peak, reply.json.len });
            }
            try std.testing.expectEqual(0, response.live);
            try std.testing.expectEqual(0, workspace.live);
        }
    }
    // Scoring handed off and released the earlier routed readers. Hold a
    // separate live remote reader across the policy change, and prove the
    // same handle was valid before revocation.
    var delivery = try Owner.acquire(&coordinator, alloc, shard, false);
    defer delivery.deinit();
    const remote = &(try delivery.reader(ids[1])).owner.remote;
    try remote.validateCurrent();
    {
        var lease = try left.beginQueryReadLease();
        defer lease.release();
        try left.local_execution.row_policy_gate.beginPreparing(.disabled);
        try std.testing.expectError(error.RowPolicyCatalogChanged, lease.search(alloc, shard));
    }
    const Change = struct {
        fn duringScoring(raw: *anyopaque) void {
            const db: *db_mod.DB = @ptrCast(@alignCast(raw));
            db.local_execution.row_policy_gate.beginPreparing(.disabled) catch unreachable;
        }
    };
    {
        db_mod.DB.test_snapshot_before_scoring = .{ .ctx = &right, .pause = Change.duringScoring };
        defer db_mod.DB.test_snapshot_before_scoring = null;
        try std.testing.expectError(error.RowPolicyCatalogChanged, right.search(alloc, shard));
    }
    try std.testing.expectError(error.RowPolicyCatalogChanged, (try ranked.reader(ids[1])).componentStats(alloc, 0));
    try std.testing.expectError(error.RowPolicyCatalogChanged, (try ranked.reader(ids[1])).searchShard(alloc, &.{right_stats}));
    try std.testing.expectError(error.RowPolicyCatalogChanged, remote.validateCurrent());
}

fn namedTextLists() !void {
    const a = std.testing.allocator;
    var left_dir = try TestDirectory.init("ranked-named-left");
    defer left_dir.cleanup();
    var right_dir = try TestDirectory.init("ranked-named-right");
    defer right_dir.cleanup();
    var left = try db_mod.DB.open(a, left_dir.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer left.close();
    var right = try db_mod.DB.open(a, right_dir.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer right.close();
    for ([_]*db_mod.DB{ &left, &right }) |db| {
        try db.setSchemaJson(a,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        try db.addIndex(.{ .name = "primary", .kind = .full_text, .config_json = "{}" });
        for ([_][]const u8{ "alpha", "beta" }) |name| try db.addIndex(.{ .name = name, .kind = .full_text, .config_json = "{\"field\":\"body\"}" });
    }
    try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"archive manual\",\"n\":2}" }}, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{
        .{ .key = "b", .value = "{\"body\":\"manual\",\"n\":3}" },
        .{ .key = "hidden", .value = "{\"body\":\"archive manual\",\"n\":100}" },
    }, .sync_level = .full_index });
    var req: db_mod.types.SearchRequest = .{
        .full_text_queries = &.{
            .{ .name = "one", .index_name = "alpha", .query = .{ .match = .{ .field = "body", .text = "archive" } } },
            .{ .name = "two", .index_name = "beta", .query = .{ .match = .{ .field = "body", .text = "manual" } } },
        },
        .highlight = .{},
        .include_all_fields = true,
        .include_stored = true,
        .limit = 100,
        .filter_doc_ids_positive = true,
        .filter_doc_ids = &.{ "a", "b" },
    };
    req.include_all_fields = false;
    req.fields = &.{"n"};
    req.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    const shard = (try @import("table_reads.zig").rankedShardRequest(a, req)) orelse return error.UnsupportedQueryRequest;
    try std.testing.expect(!shard.include_stored and shard.highlight == null);
    const ids = [_]u64{ 21, 34 };
    var population = req;
    population.highlight = null;
    population.full_text_queries = &.{
        .{ .name = "one", .index_name = "alpha", .query = .{ .match = .{ .field = "body", .text = "archive" } } },
        .{ .name = "two", .index_name = "primary", .query = .{ .match = .{ .field = "body", .text = "manual" } } },
    };
    population.aggregations_json =
        \\{"all":{"type":"significant_terms","field":"body"},"subset":{"type":"significant_terms","field":"body","background_filter":{"match":{"body":"archive"}}}}
    ;
    const routes = @import("table_reads.zig");
    try std.testing.expect(try routes.rankedShardRequest(a, population) == null);
    population.primary_text_index_name = "primary";
    const full = (try routes.rankedShardRequest(a, population)) orelse return error.UnsupportedQueryRequest;
    var l: Group = .{ .db = &left, .request = &full, .group_id = ids[0], .table_id = 7, .topology_epoch = 5 };
    var r: Group = .{ .db = &right, .request = &full, .group_id = ids[1], .table_id = 7, .topology_epoch = 5 };
    // Fail on the second real owner after the first pin succeeds.
    // Reuse the participants to verify no fence or proof survived.
    var invalid = full;
    invalid.minimum_revision = 1;
    r.request = &invalid;
    try std.testing.expectError(error.UnsupportedQueryRequest, sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ l.participant(), r.participant() }, &ids, .{ .table_id = 7, .topology_epoch = 5 }));
    try std.testing.expect(l.held == null and r.held == null and l.target == null and r.target == null);
    r.request = &full;
    var cohort = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ l.participant(), r.participant() }, &ids, .{ .table_id = 7, .topology_epoch = 5 });
    defer cohort.deinit();
    var first: Group = .{ .db = &left, .request = &shard, .group_id = ids[0], .table_id = 7, .topology_epoch = 5 };
    var second: Group = .{ .db = &right, .request = &shard, .group_id = ids[1], .table_id = 7, .topology_epoch = 5 };
    var ranked = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ first.participant(), second.participant() }, &ids, .{ .table_id = 7, .topology_epoch = 5 });
    defer ranked.deinit();
    try std.testing.expect(first.held == null and second.held == null);
    {
        const options = sc.Options{ .table_id = 7, .topology_epoch = 5, .allow_single_publication = true };
        var old = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ first.participant(), second.participant() }, &ids, options);
        defer old.deinit();
        try std.testing.expect(try right.executor.pauseWorker("beta"));
        var paused = true;
        defer if (paused) right.executor.resumeWorker("beta");
        try right.batch(.{ .writes = &.{.{ .key = "b", .value = "{\"body\":\"replacement\",\"n\":79}" }}, .sync_level = .write });
        try right.executor.waitForIndexes(right.core.nextDerivedSequence(), &.{"alpha"});
        try std.testing.expectError(error.IndexRebuilding, sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ first.participant(), second.participant() }, &ids, options));
        var info = query_api.QueryResponseMeta{};
        defer info.deinit(a);
        var rows = try routes.executeRankedCohort(a, &ids, req, &old, &info);
        defer rows.deinit();
        try std.testing.expectEqual(2, rows.hits.len);
        try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, info.aggregation_results[0].value_json.?));
        try std.testing.expectEqual(1, info.shard_reads[1].read_revision);
        try std.testing.expectEqual(1, info.shard_reads[1].target_revision);
        // Alpha already published 2. Beta still owns the pending primary.
        // Complete and supersede both lists before polling this reader.
        var pending = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{second.participant()}, ids[1..], options);
        defer pending.deinit();
        const pin = try pending.reader(ids[1]);
        try std.testing.expect(pin.canAlign());
        try std.testing.expect(!try pin.alignReserved());
        try std.testing.expectEqual(1, pin.revision());
        right.executor.resumeWorker("beta");
        paused = false;
        try right.executor.waitForIndexes(2, &.{ "alpha", "beta" });
        try right.batch(.{ .writes = &.{.{ .key = "b", .value = "{\"body\":\"manual archive\",\"n\":900}" }}, .sync_level = .full_index });
        try std.testing.expect(try pin.alignReserved());
        try std.testing.expectEqual(2, pin.revision());
        for (0..2) |i| {
            const stats = try pin.componentStats(a, i);
            defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(a, stats);
            try std.testing.expectEqual(0, stats[0].term_doc_freqs[0].doc_freq);
        }
    }
    try left.batch(.{ .deletes = &.{"a"}, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{.{ .key = "b", .value = "{\"body\":\"replacement\",\"n\":80}" }}, .sync_level = .full_index });
    // Each owner fits the limit independently. The combined domain
    // must be rejected before publishing either metrics or diagnostics.
    var rejected: query_api.QueryResponseMeta = .{};
    defer rejected.deinit(a);
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &ids, population, &cohort, &rejected, 1));
    try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &ids, req, &ranked, &rejected, 1));
    try std.testing.expectEqual(0, rejected.shard_reads.len);
    try std.testing.expectEqual(0, rejected.aggregation_results.len);
    var population_meta: query_api.QueryResponseMeta = .{};
    defer population_meta.deinit(a);
    var hits = try routes.executeRankedCohortBounded(a, &ids, population, &cohort, &population_meta, 2);
    defer hits.deinit();
    try std.testing.expectEqual(2, hits.hits.len);
    try std.testing.expectEqual(2, population_meta.aggregation_results.len);
    for (population_meta.aggregation_results) |metric| {
        const metadata = try std.json.parseFromSlice(std.json.Value, a, metric.metadata_json.?, .{});
        defer metadata.deinit();
        const all = std.mem.eql(u8, metric.name, "all");
        try std.testing.expectEqual(@as(i64, 2), metadata.value.object.get("fg_doc_count").?.integer);
        try std.testing.expectEqual(@as(i64, if (all) 2 else 1), metadata.value.object.get("bg_doc_count").?.integer);
    }
    // Both lists use body. The second term matches the sole authorized
    // right-hand row, while the first matches only an excluded row.
    const right_pin = try ranked.reader(ids[1]);
    try std.testing.expectError(error.CatalogGenerationChanged, right_pin.componentStats(a, 2));
    for (0..2) |i| {
        const stats = try right_pin.componentStats(a, i);
        defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(a, stats);
        try std.testing.expectEqual(1, stats.len);
        try std.testing.expectEqual(1, stats[0].global_doc_count);
        try std.testing.expectEqual(1, stats[0].term_doc_freqs.len);
        try std.testing.expectEqual(@as(u32, @intCast(i)), stats[0].term_doc_freqs[0].doc_freq);
    }
    try std.testing.expectError(error.CatalogGenerationChanged, right_pin.searchComponents(a, &.{&.{}}));
    var meta: query_api.QueryResponseMeta = .{};
    defer meta.deinit(a);
    var page = try @import("table_reads.zig").executeRankedCohort(a, &ids, req, &ranked, &meta);
    defer page.deinit();
    try std.testing.expectEqual(2, meta.shard_reads.len);
    try std.testing.expectEqual(2, page.hits.len);
    try std.testing.expectEqualStrings("{\"type\":\"full_text\",\"field\":\"body\"}", page.read_projection orelse return error.MissingReadProjection);
    try std.testing.expectEqual(@as(f64, 5), try std.fmt.parseFloat(f64, meta.aggregation_results[0].value_json.?));
    for (page.hits) |hit| {
        const both = std.mem.eql(u8, hit.id, "a");
        try std.testing.expect(both or std.mem.eql(u8, hit.id, "b"));
        try std.testing.expectEqualStrings(if (both) "{\"n\":2}" else "{\"n\":3}", hit.stored_data.?);
        try std.testing.expectEqual(1, hit.highlights.len);
        const fragment = hit.highlights[0].fragments[0];
        try std.testing.expectEqualStrings(if (both) "archive manual" else "manual", fragment.text);
        try std.testing.expectEqual(@as(usize, if (both) 2 else 1), fragment.spans.len);
    }
    req.limit = 1;
    req.offset = 1;
    var next_meta: query_api.QueryResponseMeta = .{};
    defer next_meta.deinit(a);
    var next_page = try @import("table_reads.zig").executeRankedCohort(a, &ids, req, &ranked, &next_meta);
    defer next_page.deinit();
    try std.testing.expectEqual(1, next_page.hits.len);
    try std.testing.expectEqualStrings(page.hits[1].id, next_page.hits[0].id);
    try std.testing.expectEqualStrings(page.hits[1].stored_data.?, next_page.hits[0].stored_data.?);
    try std.testing.expectEqual(1, next_page.hits[0].highlights.len);
    try std.testing.expectEqualStrings("5", next_meta.aggregation_results[0].value_json.?);
    req.offset = 0;
    req.include_stored = false;
    req.fields = &.{};
    for ([_]bool{ true, false }) |highlight| {
        if (!highlight) req.highlight = null;
        var key_meta: query_api.QueryResponseMeta = .{};
        defer key_meta.deinit(a);
        var keys = try @import("table_reads.zig").executeRankedCohort(a, &ids, req, &ranked, &key_meta);
        defer keys.deinit();
        try std.testing.expectEqual(1, keys.hits.len);
        try std.testing.expect(keys.hits[0].stored_data == null);
        try std.testing.expectEqual(@as(usize, @intFromBool(highlight)), keys.hits[0].highlights.len);
        try std.testing.expectEqualStrings("5", key_meta.aggregation_results[0].value_json.?);
        if (!highlight) {
            const Page = db_mod.DB.RankedStatement.NumericPage;
            var duplicates = [_]db_mod.types.SearchHit{ keys.hits[0], keys.hits[0] };
            try std.testing.expectError(error.CatalogGenerationChanged, Page.init(a, &.{}, &duplicates));
            var pending = try Page.init(a, &.{}, keys.hits);
            defer pending.deinit();
            try std.testing.expectError(error.CatalogGenerationChanged, pending.finish(&.{}));
        }
    }
    var no_page: query_api.QueryResponseMeta = .{};
    defer no_page.deinit(a);
    req.count_only = true;
    req.limit = 0;
    var count = try @import("table_reads.zig").executeRankedCohort(a, &ids, req, &ranked, &no_page);
    defer count.deinit();
    try std.testing.expectEqual(0, count.hits.len);
    try std.testing.expectEqual(2, count.total_hits);
    try std.testing.expectEqualStrings("5", no_page.aggregation_results[0].value_json.?);
}

const ParentReduction = enum { none, labels, sum, unit, all_units, overlap, split, unit_total, unit_numeric, unit_rows, unit_keys, unit_keys_total };

fn groupedParents(comptime Owner: type, comptime chunks: bool, mode: ParentReduction) !void {
    errdefer std.debug.print("groupedParents chunks={} mode={s}\n", .{ chunks, @tagName(mode) });
    const aggregate = mode == .labels or mode == .sum;
    const bare = mode == .unit_rows or mode == .unit_keys or mode == .unit_keys_total;
    const reduce_units = mode == .unit_numeric or mode == .unit_total or mode == .unit_keys_total or mode == .overlap or mode == .split;
    const unit = reduce_units or bare or mode == .unit or mode == .all_units or mode == .overlap;
    const last = if (mode == .overlap) @as([]const u8, "a") else "z";
    const a = std.testing.allocator;
    var left_dir = try TestDirectory.init("grouped-left");
    defer left_dir.cleanup();
    var right_dir = try TestDirectory.init("grouped-right");
    defer right_dir.cleanup();
    var resources = @import("antfly_local_sources").storage_resource_manager.ResourceManager.init(.{});
    defer resources.deinit(a);
    const options = db_mod.OpenOptions{ .resource_manager = &resources, .enrichment = .{ .owner_id = "worker", .enable_without_producers = true } };
    var left = try db_mod.DB.open(a, left_dir.path(), options);
    defer left.close();
    var right = try db_mod.DB.open(a, right_dir.path(), options);
    defer right.close();
    // Both encodings repeat "archive launch " for multiple passages.
    const archive = "archive launch archive launch archive launch archive launch archive launch ";
    const encoded = "YXJjaGl2ZSBsYXVuY2ggYXJjaGl2ZSBsYXVuY2ggYXJjaGl2ZSBsYXVuY2ggYXJjaGl2ZSBsYXVuY2ggYXJjaGl2ZSBsYXVuY2gg";
    for ([_]*db_mod.DB{ &left, &right }, [_][]const u8{ "a", last }) |db, key| {
        try db.setSchemaJson(a,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        try db.addIndex(.{ .name = "parents", .kind = .full_text, .config_json = "{}" });
        if (unit) try db.addEnrichment(.{ .name = "units", .kind = .asset, .field = "body", .content_type = "application/json", .producer_json = "{\"type\":\"document_extraction\",\"config\":{}}" }) else try db.addEnrichment(.{ .name = "units", .kind = .asset, .field = "body", .content_type = "text/plain", .producer_json = "{\"type\":\"copy\"}" });
        if (chunks) try db.addEnrichment(.{ .name = "passages", .kind = .chunk, .source_artifact_name = "units", .field = "text", .chunk_size = if (unit) 30 else 32, .chunk_overlap = 0 });
        try db.addIndex(.{ .name = "unit_text", .kind = .full_text, .config_json = if (chunks) "{\"sources\":[{\"artifact\":\"passages\",\"field\":\"text\"}]}" else "{\"sources\":[{\"artifact\":\"units\",\"field\":\"text\"}]}" });
        try db.batch(.{ .writes = &.{
            .{ .key = key, .value = if (unit) "{\"body\":\"data:text/plain;base64," ++ encoded ++ encoded ++ encoded ++ encoded ++ "\",\"source_id\":\"wanted\"}" else "{\"body\":\"" ++ archive ++ archive ++ archive ++ archive ++ "\",\"source_id\":\"wanted\",\"n\":3,\"label\":\"amber\"}" },
        }, .sync_level = .enrichments });
        if (aggregate and db == &left) try db.batch(.{ .writes = &.{
            .{ .key = "b", .value = "{\"body\":\"archive launch archive launch archive launch archive launch \",\"source_id\":\"wanted\",\"n\":3,\"label\":\"amber\"}" },
        }, .sync_level = .enrichments });
        try db.runUntilIdle();
    }
    const keys = @import("antfly_local_sources").storage_internal_keys;
    const left_unit = try keys.documentUnitArtifactKeyAlloc(a, "a", "units", "document:000001");
    defer a.free(left_unit);
    const right_unit = try keys.documentUnitArtifactKeyAlloc(a, "z", "units", "document:000001");
    defer a.free(right_unit);
    if (mode == .split) {
        // Model disjoint ranges by swapping only the extracted payloads.
        // The posting lists and source ordinals stay on the original DBs.
        const first = try left.core.store.get(a, left_unit);
        defer a.free(first);
        const second = try right.core.store.get(a, right_unit);
        defer a.free(second);
        try right.core.store.put(left_unit, first);
        try left.core.store.put(right_unit, second);
        try left.core.store.delete(left_unit);
        try right.core.store.delete(right_unit);
    }
    const routes = @import("table_reads.zig");
    const contract = @import("antfly_local_sources").api_query_contract;
    var parsed = try contract.parsePublicQueryRequest(a, null, "docs", if (mode == .unit_rows)
        \\{"full_text_index":"unit_text","full_text_search":{"query":"archive"},"fields":["text"],"limit":3,"hierarchy":{"group_by":{"level":"unit"}}}
    else if (mode == .unit_keys or mode == .unit_keys_total)
        \\{"full_text_index":"unit_text","full_text_search":{"query":"archive"},"fields":[],"limit":3,"hierarchy":{"group_by":{"level":"unit"}}}
    else if (unit)
        \\{"full_text_index":"unit_text","full_text_search":{"query":"archive"},"fields":["text"],"filter_query":{"term":{"path":"/source_id","value":"wanted"}},"limit":1,"hierarchy":{"group_by":{"level":"unit","matches":{"limit":2,"fields":["text"]}}},"consistency":{"mode":"published"}}
    else
        \\{"full_text_index":"unit_text","full_text_search":{"query":"archive"},"fields":["label"],"filter_query":{"term":{"path":"/source_id","value":"wanted"}},"limit":1,"hierarchy":{"group_by":{"level":"source","matches":{"limit":2,"fields":["text"]}}},"consistency":{"mode":"published"}}
    );
    defer parsed.deinit(a);
    var req = parsed.req;
    if (mode == .split or mode == .all_units or mode == .overlap) req.limit = 3;
    if (mode == .unit_numeric) req.aggregations_json =
        \\{"chars":{"type":"sum","field":"provenance.char_end"}}
    else if (reduce_units) req.aggregations_json =
        \\{"units":{"type":"terms","field":"unit_id"}}
    ;
    if (mode == .sum) req.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    if (mode == .labels) req.aggregations_json =
        \\{"labels":{"type":"significant_terms","field":"label"}}
    ;
    const shard = (try routes.rankedShardRequest(a, req)) orelse return error.MissingParentPlan;
    // Retain a second physical owner over the RPC path while both
    // shards change after admission and before the first search.
    var registry = try WirePeer.registry.Registry.init(a, std.testing.io, 42, 5, 5, 30 * std.time.ns_per_s);
    defer registry.deinit();
    var peer = WirePeer{ .lifetime = &registry, .db = &right };
    var local_peer = WirePeer{ .lifetime = &registry, .db = &left };
    var coordinator = @import("table_reads.zig").ProvisionedTableReadSource{
        .replica_root_dir = "",
        .catalog = .{ .ptr = &peer, .vtable = &.{ .admin_snapshot = undefined, .free_admin_snapshot = undefined } },
        .distributed_router = .{ .ptr = &peer, .vtable = &.{ .local_node_id = WirePeer.localNode, .local_status = WirePeer.status, .group_leader_node_id = WirePeer.leader, .node_base_uri = WirePeer.endpoint } },
        .read_safety_barrier = undefined,
        .local_read_source = local_peer.source(),
        .distributed_executor = .{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = WirePeer.execute } },
    };
    var stage: []const u8 = "prepare owner plan";
    errdefer std.debug.print("grouped owner stage={s}\n", .{stage});
    var held: ?Owner.Pins = if (chunks) blk: {
        const plan = (try routes.ownerRankedShardRequest(a, req)) orelse return error.MissingParentPlan;
        stage = "acquire routed pins";
        break :blk try Owner.acquire(&coordinator, a, plan, false);
    } else null;
    stage = "local control";
    defer if (held) |*pinned| pinned.deinit();
    const ids = [_]u64{ 21, 34 };
    var l = Group{ .db = &left, .request = &shard, .group_id = 21, .table_id = 7, .topology_epoch = 5 };
    var r = Group{ .db = &right, .request = &shard, .group_id = 34, .table_id = 7, .topology_epoch = 5 };
    var pins = try sc.acquireRouted(db_mod.DB.RankedStatement, a, &.{ l.participant(), r.participant() }, &ids, .{ .table_id = 7, .topology_epoch = 5 });
    defer pins.deinit();
    if (mode == .split) {
        try left.core.store.delete(right_unit);
        try right.core.store.delete(left_unit);
    } else {
        try left.batch(.{ .deletes = &.{"a"}, .sync_level = .enrichments });
        try right.batch(.{ .writes = &.{.{ .key = last, .value = if (unit) "{\"body\":\"data:text/plain;base64,Y2hhbmdlZA==\",\"source_id\":\"wanted\"}" else "{\"body\":\"archive changed\",\"source_id\":\"wanted\",\"label\":\"cobalt\"}" }}, .sync_level = .enrichments });
        try left.runUntilIdle();
        try right.runUntilIdle();
    }
    var meta: query_api.QueryResponseMeta = .{};
    defer meta.deinit(a);
    if (reduce_units) {
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &ids, req, &pins, &meta, 1));
        try std.testing.expectEqual(0, meta.aggregation_results.len);
    }
    if (aggregate) {
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &ids, req, &pins, &meta, 2));
        try std.testing.expectEqual(0, meta.shard_reads.len);
        try std.testing.expectEqual(0, meta.aggregation_results.len);
    }
    if (reduce_units or aggregate) {
        const limit = resources.sliceStats(.search_aggregation_working_set).hard_limit_bytes;
        // Deny both initial admission and a later allocation while
        // resolving the member. A retry reuses the original envelopes.
        const admissions: []const u64 = if (reduce_units) &.{ 0, 1024 } else &.{0};
        for (admissions) |available| {
            var occupied = try resources.reserve(.search_aggregation_working_set, limit - available);
            defer occupied.release();
            try std.testing.expectError(error.ResourceBudgetExceeded, routes.executeRankedCohort(a, &ids, req, &pins, &meta));
            try std.testing.expectEqual(limit - available, resources.sliceStats(.search_aggregation_working_set).used_bytes);
            try std.testing.expectEqual(0, meta.aggregation_results.len);
            try std.testing.expectEqual(0, meta.shard_reads.len);
        }
    }
    var result = try routes.executeRankedCohort(a, &ids, req, &pins, &meta);
    defer result.deinit();
    if (reduce_units) {
        const charge = resources.sliceStats(.search_aggregation_working_set);
        try std.testing.expectEqual(0, charge.used_bytes);
        const metric = meta.aggregation_results[0];
        if (mode == .unit_numeric) {
            try std.testing.expectEqualStrings("600", metric.value_json.?);
        } else {
            try std.testing.expectEqual(1, metric.buckets.len);
            try std.testing.expectEqual(if (mode == .overlap) @as(i64, 1) else 2, metric.buckets[0].count);
        }
    }
    if (unit) {
        // The bounded distinct merge only proves an exact count after
        // exhausting the union. The one-row page proves a lower bound.
        try std.testing.expectEqual(if (mode == .unit) @as(db_mod.types.TotalHitsRelation, .gte) else .exact, result.total_hits_relation);
        try std.testing.expectEqual(if (mode == .unit or mode == .overlap) @as(u32, 1) else 2, result.total_hits);
    } else try std.testing.expectEqual(if (aggregate) @as(usize, 3) else 2, result.total_hits);
    if (mode == .sum) try std.testing.expectEqualStrings("9", meta.aggregation_results[0].value_json.?);
    if (mode == .labels) {
        try std.testing.expectEqual(1, meta.aggregation_results.len);
        const metric = meta.aggregation_results[0];
        const metadata = try std.json.parseFromSlice(std.json.Value, a, metric.metadata_json.?, .{});
        defer metadata.deinit();
        try std.testing.expectEqual(@as(i64, 3), metadata.value.object.get("fg_doc_count").?.integer);
        try std.testing.expectEqual(@as(i64, 3), metadata.value.object.get("bg_doc_count").?.integer);
    }
    try std.testing.expectEqual(if (bare or mode == .split or mode == .all_units) @as(usize, 2) else 1, result.hits.len);
    if (held) |*pinned| {
        var observed: query_api.QueryResponseMeta = .{};
        defer observed.deinit(a);
        stage = "routed reduction";
        var routed_page = try routes.executeRankedCohort(a, &ids, req, pinned, &observed);
        defer routed_page.deinit();
        try std.testing.expectEqual(result.total_hits, routed_page.total_hits);
        try std.testing.expectEqual(result.total_hits_relation, routed_page.total_hits_relation);
        try std.testing.expectEqual(result.hits.len, routed_page.hits.len);
        for (result.hits, routed_page.hits) |expected_row, hit| {
            try std.testing.expectEqualStrings(expected_row.id, hit.id);
            if (expected_row.stored_data) |bytes| {
                try std.testing.expectEqualStrings(bytes, hit.stored_data.?);
            } else try std.testing.expect(hit.stored_data == null);
            if (bare) try expectUnitRow(hit, mode);
            try std.testing.expectEqual(expected_row.chunk_hits.len, hit.chunk_hits.len);
            for (expected_row.chunk_hits, hit.chunk_hits) |expected, actual| try std.testing.expectEqualStrings(expected.id, actual.id);
        }
        if (reduce_units) {
            const metric = observed.aggregation_results[0];
            if (mode == .unit_numeric) {
                try std.testing.expectEqualStrings("600", metric.value_json.?);
            } else {
                try std.testing.expectEqual(1, metric.buckets.len);
                try std.testing.expectEqual(if (mode == .overlap) @as(i64, 1) else 2, metric.buckets[0].count);
            }
        }
        try std.testing.expectEqual(meta.aggregation_results.len, observed.aggregation_results.len);
        if (mode == .sum) try std.testing.expectEqualStrings("9", observed.aggregation_results[0].value_json.?);
        if (mode == .labels) {
            const stats = try std.json.parseFromSlice(std.json.Value, a, observed.aggregation_results[0].metadata_json.?, .{});
            defer stats.deinit();
            try std.testing.expectEqual(@as(i64, 3), stats.value.object.get("fg_doc_count").?.integer);
            try std.testing.expectEqual(@as(i64, 3), stats.value.object.get("bg_doc_count").?.integer);
        }
    }
    if (mode == .split) {
        for (result.hits) |row| {
            try std.testing.expectEqual(2, row.chunk_hits.len);
            try std.testing.expect(std.mem.indexOf(u8, row.stored_data.?, "launch") != null);
            for (row.chunk_hits) |child| try std.testing.expectEqualStrings(row.artifact_ref.?.document_id, child.artifact_ref.?.document_id);
        }
        return;
    }
    if (bare) {
        for (result.hits) |row| try expectUnitRow(row, mode);
        for (try pins.orderedReaders(&ids)) |*entry| {
            var local = try entry.value.search(a, &.{});
            defer local.result.deinit();
            try std.testing.expectEqual(1, local.result.hits.len);
            try expectUnitRow(local.result.hits[0], mode);
        }
        return;
    }
    const winner = result.hits[0];
    try std.testing.expect(std.mem.indexOf(u8, winner.stored_data.?, if (unit) "launch" else "amber") != null);
    if (unit and winner.chunk_hits.len != 2) return error.UnexpectedPassageCount;
    if (unit and std.mem.eql(u8, winner.chunk_hits[0].id, winner.chunk_hits[1].id)) return error.DuplicatePassage;
    try std.testing.expectEqual(if (chunks) @as(usize, 2) else 1, winner.chunk_hits.len);
    if (unit) {
        try std.testing.expect(winner.artifact_ref.?.unit_id != null);
        try std.testing.expect(std.mem.indexOf(u8, winner.stored_data.?, "_hierarchy_unit_revision_token") == null);
        const readers = try pins.orderedReaders(&ids);
        // The single-owner path expands and hydrates locally, without
        // consulting a coordinator or reopening the updated database.
        for (readers) |*entry| {
            var local = try entry.value.search(a, &.{});
            defer local.result.deinit();
            try std.testing.expectEqual(1, local.result.hits.len);
            if (mode == .unit_numeric) {
                try std.testing.expectEqualStrings("300", local.result.statement_aggregations[0].value_json.?);
            } else if (reduce_units) {
                const buckets = local.result.statement_aggregations[0].buckets;
                try std.testing.expectEqual(1, buckets.len);
                try std.testing.expectEqual(@as(i64, 1), buckets[0].count);
            }
            const row = local.result.hits[0];
            try std.testing.expectEqual(2, row.chunk_hits.len);
            try std.testing.expect(std.mem.indexOf(u8, row.stored_data.?, "launch") != null);
        }
        // A stale unit must never replace the revision proved by the passages.
        var stale = winner;
        stale.stored_data = try a.dupe(u8, "{\"_hierarchy_unit_revision_token\":\"other\"}");
        defer a.free(stale.stored_data.?);
        const owner: usize = if (std.mem.eql(u8, winner.artifact_ref.?.document_id, "a")) 0 else 1;
        if (mode != .overlap) try std.testing.expect(!try readers[1 - owner].value.hydrateShardUnit(a, &stale, req));
        try std.testing.expectError(error.IndexRebuilding, readers[owner].value.hydrateShardUnit(a, &stale, req));
    }
    for (winner.chunk_hits) |child| {
        if (unit) try std.testing.expect(std.mem.indexOf(u8, child.stored_data.?, "_artifact_unit_fingerprint") == null);
        try std.testing.expectEqualStrings(if (unit) winner.artifact_ref.?.document_id else winner.id, child.artifact_ref.?.document_id);
        if (std.mem.indexOf(u8, child.stored_data.?, "launch") == null) return error.MissingOriginalPassage;
    }
}

fn expectUnitRow(row: db_mod.types.SearchHit, mode: ParentReduction) !void {
    try std.testing.expect(row.artifact_ref.?.unit_id != null);
    try std.testing.expectEqual(0, row.chunk_hits.len);
    if (mode == .unit_keys or mode == .unit_keys_total) {
        try std.testing.expect(row.stored_data == null);
    } else {
        const data = row.stored_data orelse return error.MissingUnitPayload;
        try std.testing.expect(std.mem.indexOf(u8, data, "launch") != null);
        try std.testing.expect(std.mem.indexOf(u8, data, "_hierarchy_unit_revision_token") == null);
    }
}

fn sparseOwners(comptime Owner: type) !void {
    const t = std.testing;
    const a = t.allocator;
    const routes = @import("table_reads.zig");
    var left_dir = try TestDirectory.init("ranked-sparse-left");
    defer left_dir.cleanup();
    var right_dir = try TestDirectory.init("ranked-sparse-right");
    defer right_dir.cleanup();
    var left = try db_mod.DB.open(a, left_dir.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer left.close();
    var right = try db_mod.DB.open(a, right_dir.path(), .{ .ttl_cleanup = .{ .enabled = false } });
    defer right.close();
    for ([_]*db_mod.DB{ &left, &right }) |db|
        try db.addIndex(.{ .name = "terms", .kind = .sparse_vector, .config_json = "{\"field\":\"sparse\",\"external\":true}", .coverage_generation = 41 });
    // Both owners have enough higher-scoring denied rows to fill the
    // entire local prefix. Only the pinned source may decide eligibility.
    try left.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"n\":2,\"tenant\":\"keep\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[2]}}}" },
        .{ .key = "b", .value = "{\"n\":8,\"tenant\":\"other\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[8]}}}" },
        .{ .key = "c", .value = "{\"n\":9,\"tenant\":\"other\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[9]}}}" },
    }, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{
        .{ .key = "x", .value = "{\"n\":5,\"tenant\":\"keep\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[5]}}}" },
        .{ .key = "y", .value = "{\"n\":6,\"tenant\":\"other\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[6]}}}" },
        .{ .key = "z", .value = "{\"n\":7,\"tenant\":\"other\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[7]}}}" },
    }, .sync_level = .full_index });
    try left.updateRange(.{ .start = "", .end = "m" });
    try right.updateRange(.{ .start = "m", .end = "" });
    try left.runUntilIdle();
    try right.runUntilIdle();
    var registry = try WirePeer.registry.Registry.init(a, std.testing.io, 42, 12, 12, 30 * std.time.ns_per_s);
    defer registry.deinit();
    var peer = WirePeer{ .lifetime = &registry, .db = &right };
    var local = WirePeer{ .lifetime = &registry, .db = &left, .reject_pin = false };
    var coordinator = routes.ProvisionedTableReadSource{
        .replica_root_dir = "",
        .catalog = .{ .ptr = &peer, .vtable = &.{ .admin_snapshot = undefined, .free_admin_snapshot = undefined } },
        .distributed_router = .{ .ptr = &peer, .vtable = &.{ .local_node_id = WirePeer.localNode, .local_status = WirePeer.status, .group_leader_node_id = WirePeer.leader, .node_base_uri = WirePeer.endpoint } },
        .read_safety_barrier = undefined,
        .local_read_source = local.source(),
        .distributed_executor = .{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = WirePeer.execute } },
    };

    const ids = [_]u64{ 21, 34 };
    const req = db_mod.types.SearchRequest{
        .sparse_queries = &.{.{ .name = "terms", .index_name = "terms", .query = .{ .indices = &.{7}, .values = &.{1}, .k = 2 } }},
        .index_alias_fences = &.{.{ .name = "terms", .incarnation = 41 }},
        .filter_query_json = "{\"term\":{\"tenant\":\"keep\"}}",
        .include_stored = true,
        .include_all_fields = false,
        .fields = &.{"n"},
        .limit = 1,
        .offset = 1,
    };
    const shard = (try routes.ownerRankedShardRequest(a, req)) orelse return error.MissingRankedPage;
    try t.expectEqual(2, shard.limit);
    {
        var pins = try Owner.acquire(&coordinator, a, shard, false);
        defer pins.deinit();
        try right.batch(.{ .deletes = &.{"x"}, .sync_level = .full_index });
        try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"n\":12,\"tenant\":\"keep\",\"_embeddings\":{\"terms\":{\"indices\":[7],\"values\":[12]}}}" }}, .sync_level = .full_index });

        var withheld = query_api.QueryResponseMeta{};
        defer withheld.deinit(a);
        try t.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &ids, req, &pins, &withheld, 1));
        try t.expectEqual(0, withheld.shard_reads.len);
        for ([_][]const u8{ "x", "a" }, [_][]const u8{ "{\"n\":5}", "{\"n\":2}" }, 0..) |key, stored, offset| {
            var page = req;
            page.offset = @intCast(offset);
            var meta = query_api.QueryResponseMeta{};
            defer meta.deinit(a);
            var result = try routes.executeRankedCohortBounded(a, &ids, page, &pins, &meta, 2);
            defer result.deinit();
            try t.expectEqual(2, meta.shard_reads.len);
            try t.expectEqual(1, result.hits.len);
            try t.expectEqualStrings(key, result.hits[0].id);
            try t.expectEqualStrings(stored, result.hits[0].stored_data.?);
        }
        peer.revoke_at_delivery = true;
        defer peer.revoke_at_delivery = false;
        try t.expectError(error.RetainedReadScopeChanged, routes.executeRankedCohort(a, &ids, req, &pins, &withheld));
        try t.expectEqual(0, withheld.shard_reads.len);
    }
    try t.expect(peer.held == null and local.held == null);
    for (registry.slots) |slot| try t.expect(slot.entry == null);

    var current = req;
    current.offset = 0;
    const fresh = (try routes.ownerRankedShardRequest(a, current)) orelse return error.MissingRankedPage;
    var pins = try Owner.acquire(&coordinator, a, fresh, false);
    defer pins.deinit();
    var meta = query_api.QueryResponseMeta{};
    defer meta.deinit(a);
    var page = try routes.executeRankedCohort(a, &ids, current, &pins, &meta);
    defer page.deinit();
    try t.expectEqual(1, page.hits.len);
    try t.expectEqualStrings("a", page.hits[0].id);
    try t.expectEqualStrings("{\"n\":12}", page.hits[0].stored_data.?);
}

fn hybridOwners(comptime Owner: type, vector_store: bool) !void {
    const a = std.testing.allocator;
    const alloc = a;
    const routes = @import("table_reads.zig");
    var left_dir = try TestDirectory.init("ranked-hybrid-left");
    defer left_dir.cleanup();
    var right_dir = try TestDirectory.init("ranked-hybrid-right");
    defer right_dir.cleanup();
    var left = try db_mod.DB.open(a, left_dir.path(), .{ .ttl_cleanup = .{ .enabled = false }, .table_storage = .{ .dense_embeddings = if (vector_store) .vector_store else .primary_lsm } });
    defer left.close();
    var right = try db_mod.DB.open(a, right_dir.path(), .{ .ttl_cleanup = .{ .enabled = false }, .table_storage = .{ .dense_embeddings = if (vector_store) .vector_store else .primary_lsm } });
    defer right.close();
    for ([_]*db_mod.DB{ &left, &right }) |db| {
        try db.setSchemaJson(a,
            \\{"version":1,"default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","additionalProperties":true,"x-antfly-dynamic-indexing":{"mode":"infer_types"}}}}}
        );
        try db.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
        try db.addIndex(.{ .name = "alternate", .kind = .full_text, .config_json = "{}" });
        try db.addIndex(.{ .name = "vec", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"cosine\",\"external\":true}" });
        try db.addIndex(.{ .name = "east", .kind = .dense_vector, .config_json = "{\"field\":\"embedding\",\"dims\":2,\"metric\":\"cosine\",\"external\":true}" });
    }
    // Empty owner ranges have no visibility summary yet. They still
    // participate in the same read proof, even when all hits are remote.
    {
        const empty_req = db_mod.types.SearchRequest{
            .index_name = "text",
            .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
            .limit = 2,
        };
        var empty_reader = blk: {
            var empty_fence = (try left.tryStatementReadFence()) orelse return error.Backpressured;
            defer empty_fence.release();
            break :blk try left.captureRankedStatementAtFence(a, empty_req, &empty_fence);
        };
        defer empty_reader.deinit();
        const empty_stats = try empty_reader.componentStats(a, 0);
        defer @import("antfly_local_sources").search_distributed_stats.deinitTextFieldStats(a, empty_stats);
    }
    // b can win a local vector slot but loses both global slots.
    // c is outside the text prefix and still contributes to the sum.
    try left.batch(.{ .writes = &.{
        .{ .key = "a", .value = "{\"body\":\"archive\",\"n\":1,\"_embeddings\":{\"vec\":[1,0],\"east\":[1,0]}}" },
        .{ .key = "b", .value = "{\"body\":\"quartz\",\"n\":100,\"_embeddings\":{\"vec\":[1,0.25],\"east\":[1,0.25]}}" },
        .{ .key = "c", .value = "{\"body\":\"archive in the long tail\",\"n\":4,\"_embeddings\":{\"vec\":[1,0.1],\"east\":[1,0.1]}}" },
    }, .sync_level = .full_index });
    try right.batch(.{ .writes = &.{
        .{ .key = "x", .value = "{\"body\":\"archive archive\",\"n\":2,\"_embeddings\":{\"vec\":[0,1],\"east\":[0,1]}}" },
        .{ .key = "y", .value = "{\"body\":\"quartz\",\"n\":3,\"_embeddings\":{\"vec\":[0.5,1],\"east\":[0.5,1]}}" },
    }, .sync_level = .full_index });
    var registry = try WirePeer.registry.Registry.init(alloc, std.testing.io, 42, 12, 12, 30 * std.time.ns_per_s);
    defer registry.deinit();
    var peer = WirePeer{ .lifetime = &registry, .db = &right };
    var local = WirePeer{ .lifetime = &registry, .db = &left, .reject_pin = false };
    var coordinator = @import("table_reads.zig").ProvisionedTableReadSource{
        .replica_root_dir = "",
        .catalog = .{ .ptr = &peer, .vtable = &.{ .admin_snapshot = undefined, .free_admin_snapshot = undefined } },
        .distributed_router = .{ .ptr = &peer, .vtable = &.{ .local_node_id = WirePeer.localNode, .local_status = WirePeer.status, .group_leader_node_id = WirePeer.leader, .node_base_uri = WirePeer.endpoint } },
        .read_safety_barrier = undefined,
        .local_read_source = local.source(),
        .distributed_executor = .{ .ptr = &peer, .clock_io = @import("antfly_runtime_abi").io_abi.Borrow.init(&std.testing.io), .vtable = &.{ .execute = WirePeer.execute } },
    };

    const req = db_mod.types.SearchRequest{
        .index_name = "text",
        .full_text = .{ .match = .{ .field = "body", .text = "archive" } },
        .dense_queries = &.{.{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 0, 1 }, .k = 2 } }},
        .limit = 2,
        .include_stored = true,
        .include_all_fields = false,
        .fields = &.{"n"},
    };
    {
        try left.updateRange(.{ .start = "", .end = "m" });
        try right.updateRange(.{ .start = "m", .end = "" });
        var parsed = try query_api.parsePublicQueryRequest(a, null, "docs",
            \\{"fields":["n"],"select":{"label":{"field":"body"}}}
        );
        defer parsed.deinit(a);
        var projected = req;
        projected.field_projection_json = parsed.req.field_projection_json;
        projected.field_projection_plan = parsed.req.field_projection_plan;
        try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, a, projected);
        projected.offset = 1;
        projected.limit = 1;
        projected.aggregations_json =
            \\{"total":{"type":"sum","field":"n"}}
        ;
        try Owner.verifyDelivery(&peer.revoke_at_delivery, &coordinator, a, projected);
        try std.testing.expect(peer.held == null and local.held == null);
        for (registry.slots) |slot| try std.testing.expect(slot.entry == null);
    }
    const shard = try routes.rankedShardRequest(a, req) orelse return error.ExpectedHybrid;
    var pins = try Owner.acquire(&coordinator, a, shard, false);
    defer pins.deinit();
    var reduce = req;
    reduce.offset = 1;
    reduce.limit = 1;
    reduce.fields = &.{"body"};
    reduce.aggregations_json =
        \\{"total":{"type":"sum","field":"n"}}
    ;
    var ordered = reduce;
    ordered.order_by = &.{ .{ .field = "_score", .desc = true }, .{ .field = "_id" } };
    const collection = try routes.rankedShardRequest(a, ordered) orelse return error.ExpectedHybridReduction;
    try std.testing.expectEqual(0, collection.order_by.len);
    var domain = try Owner.acquire(&coordinator, a, collection, false);
    defer domain.deinit();
    var metrics = reduce;
    metrics.offset = 0;
    metrics.limit = 0;
    metrics.count_only = true;
    metrics.fields = &.{};
    metrics.include_stored = false;
    const metric_shard = try routes.rankedShardRequest(a, metrics) orelse return error.ExpectedMetricReduction;
    var metric_pins = try Owner.acquire(&coordinator, a, metric_shard, true);
    defer metric_pins.deinit();
    {
        // An explicit match-all is an exhaustive text component. Unlike
        // a vector-only request it must include non-neighbors.
        var exhaustive = reduce;
        exhaustive.full_text = .{ .match_all = {} };
        const all_shard = try routes.rankedShardRequest(a, exhaustive) orelse return error.ExpectedMatchAllReduction;
        var all_pins = try Owner.acquire(&coordinator, a, all_shard, false);
        defer all_pins.deinit();
        var all_meta = query_api.QueryResponseMeta{};
        defer all_meta.deinit(a);
        var all_page = try routes.executeRankedCohort(a, &.{ 21, 34 }, exhaustive, &all_pins, &all_meta);
        defer all_page.deinit();
        try std.testing.expectEqual(2, all_meta.shard_reads.len);
        try std.testing.expectEqualStrings("110", all_meta.aggregation_results[0].value_json.?);
    }
    var vectors = reduce;
    vectors.full_text = null;
    vectors.index_name = null;
    vectors.offset = 0;
    vectors.limit = 1;
    vectors.dense_queries = &.{
        .{ .name = "vec", .index_name = "vec", .query = .{ .vector = &.{ 0, 1 }, .k = 1 } },
        .{ .name = "east", .index_name = "east", .query = .{ .vector = &.{ 1, 0 }, .k = 1 } },
    };
    var single = vectors;
    single.dense_queries = vectors.dense_queries[0..1];
    const single_shard = try routes.rankedShardRequest(a, single) orelse return error.ExpectedSingleReduction;
    var single_pins = try Owner.acquire(&coordinator, a, single_shard, false);
    defer single_pins.deinit();
    const vector_shard = try routes.rankedShardRequest(a, vectors) orelse return error.ExpectedVectorReduction;
    var vector_pins = try Owner.acquire(&coordinator, a, vector_shard, false);
    defer vector_pins.deinit();
    var vector_count = metrics;
    vector_count.index_name = null;
    vector_count.full_text = null;
    vector_count.dense_queries = vectors.dense_queries;
    const zero_shard = try routes.rankedShardRequest(a, vector_count) orelse return error.ExpectedZeroVectorReduction;
    var zero_pins = try Owner.acquire(&coordinator, a, zero_shard, false);
    defer zero_pins.deinit();
    var background = ordered;
    background.aggregations_json =
        \\{"all":{"type":"significant_terms","field":"body","min_doc_count":2},"matching":{"type":"significant_terms","field":"body","min_doc_count":2,"background_filter":{"match":{"body":"archive"}}}}
    ;
    try std.testing.expect(try routes.rankedShardRequest(a, background) == null);
    var unanchored = vectors;
    unanchored.aggregations_json = background.aggregations_json;
    try std.testing.expect(try routes.ownerRankedShardRequest(a, unanchored) == null);
    const background_shard = try routes.ownerRankedShardRequest(a, background) orelse return error.ExpectedHybridBackground;
    var background_pins = try Owner.acquire(&coordinator, a, background_shard, false);
    defer background_pins.deinit();
    var multi = background;
    multi.full_text = null;
    // Use an indexed term for the second list. The English analyzer drops "other".
    multi.full_text_queries = &.{
        .{ .name = "archives", .index_name = "alternate", .query = .{ .match = .{ .field = "body", .text = "archive" } } },
        .{ .name = "minerals", .index_name = "text", .query = .{ .match = .{ .field = "body", .text = "quartz" } } },
    };
    multi.aggregations_json =
        \\{"all":{"type":"significant_terms","field":"body","min_doc_count":3},"matching":{"type":"significant_terms","field":"body","min_doc_count":3,"background_filter":{"match":{"body":"archive"}}}}
    ;
    try std.testing.expectError(error.UnsupportedQueryRequest, routes.ownerRankedShardRequest(a, multi));
    multi.primary_text_index_name = "missing";
    try std.testing.expectError(error.UnsupportedQueryRequest, routes.ownerRankedShardRequest(a, multi));
    multi.primary_text_index_name = "text";
    try std.testing.expect(try routes.rankedShardRequest(a, multi) == null);
    const multi_shard = try routes.ownerRankedShardRequest(a, multi) orelse return error.ExpectedMultiHybridBackground;
    var multi_pins = try Owner.acquire(&coordinator, a, multi_shard, false);
    defer multi_pins.deinit();
    try right.batch(.{ .deletes = &.{"x"}, .sync_level = .full_index });
    try left.batch(.{ .writes = &.{.{ .key = "a", .value = "{\"body\":\"replacement\",\"n\":9,\"_embeddings\":{\"vec\":[0,1],\"east\":[0,1]}}" }}, .sync_level = .full_index });
    for (0..2) |_| {
        var meta = query_api.QueryResponseMeta{};
        defer meta.deinit(a);
        var page = try routes.executeRankedCohort(a, &.{ 21, 34 }, req, &pins, &meta);
        defer page.deinit();
        try std.testing.expectEqual(2, meta.shard_reads.len);
        try std.testing.expectEqual(2, page.hits.len);
        try std.testing.expectEqualStrings("x", page.hits[0].id);
        try std.testing.expectEqualStrings("{\"n\":2}", page.hits[0].stored_data.?);
        try std.testing.expectEqual(2, page.hits[0].index_scores.len);

        var reduced = query_api.QueryResponseMeta{};
        defer reduced.deinit(a);
        var next = try routes.executeRankedCohort(a, &.{ 21, 34 }, ordered, &domain, &reduced);
        defer next.deinit();
        try std.testing.expectEqual(1, next.hits.len);
        try std.testing.expectEqual(2, next.hits[0].sort_values.len);
        try std.testing.expectEqual(@as(f64, next.hits[0].score.?), next.hits[0].sort_values[0].float);
        try std.testing.expectEqualStrings(next.hits[0].id, next.hits[0].sort_values[1].string);
        try std.testing.expectEqualStrings(page.hits[1].id, next.hits[0].id);
        try std.testing.expect(std.mem.indexOf(u8, next.hits[0].stored_data.?, "\"n\"") == null);
        try std.testing.expectEqualStrings("10", reduced.aggregation_results[0].value_json.?);
        try std.testing.expectEqual(2, reduced.shard_reads.len);

        // The fused foreground includes the text tail c and vector-only y.
        // Both backgrounds still see the old a and the deleted remote x.
        var stats = query_api.QueryResponseMeta{};
        defer stats.deinit(a);
        var ranked = try routes.executeRankedCohort(a, &.{ 21, 34 }, background, &background_pins, &stats);
        defer ranked.deinit();
        try std.testing.expectEqual(1, ranked.hits.len);
        try std.testing.expectEqualStrings(next.hits[0].id, ranked.hits[0].id);
        try std.testing.expectEqual(2, stats.aggregation_results.len);
        for (stats.aggregation_results) |metric| {
            const metadata = try std.json.parseFromSlice(std.json.Value, a, metric.metadata_json.?, .{});
            defer metadata.deinit();
            const all = std.mem.eql(u8, metric.name, "all");
            try std.testing.expectEqual(@as(i64, 4), metadata.value.object.get("fg_doc_count").?.integer);
            try std.testing.expectEqual(@as(i64, if (all) 5 else 3), metadata.value.object.get("bg_doc_count").?.integer);
            // Only archive occurs in two or more foreground documents.
            try std.testing.expectEqual(1, metric.buckets.len);
            try std.testing.expectEqual(3, metric.buckets[0].count);
            try std.testing.expectEqual(@as(?i64, 3), metric.buckets[0].bg_count);
        }

        // The second scorer brings b into the foreground. Both vector
        // winners are already present, so the union contains five rows.
        var multi_meta = query_api.QueryResponseMeta{};
        defer multi_meta.deinit(a);
        var multi_page = try routes.executeRankedCohort(a, &.{ 21, 34 }, multi, &multi_pins, &multi_meta);
        defer multi_page.deinit();
        try std.testing.expectEqual(1, multi_page.hits.len);
        try std.testing.expectEqual(2, multi_meta.aggregation_results.len);
        for (multi_meta.aggregation_results) |metric| {
            const metadata = try std.json.parseFromSlice(std.json.Value, a, metric.metadata_json.?, .{});
            defer metadata.deinit();
            const all = std.mem.eql(u8, metric.name, "all");
            try std.testing.expectEqual(@as(i64, 5), metadata.value.object.get("fg_doc_count").?.integer);
            try std.testing.expectEqual(@as(i64, if (all) 5 else 3), metadata.value.object.get("bg_doc_count").?.integer);
            try std.testing.expectEqual(1, metric.buckets.len);
            try std.testing.expectEqual(3, metric.buckets[0].count);
            try std.testing.expectEqual(@as(?i64, 3), metric.buckets[0].bg_count);
        }

        var limited = query_api.QueryResponseMeta{};
        defer limited.deinit(a);
        try std.testing.expectError(error.QueryCandidateBudgetExceeded, routes.executeRankedCohortBounded(a, &.{ 21, 34 }, reduce, &domain, &limited, 2));
        try std.testing.expectEqual(0, limited.aggregation_results.len);

        var counts = query_api.QueryResponseMeta{};
        defer counts.deinit(a);
        var empty = try routes.executeRankedCohort(a, &.{ 34, 21 }, metrics, &metric_pins, &counts);
        defer empty.deinit();
        try std.testing.expectEqual(0, empty.hits.len);
        try std.testing.expectEqual(3, empty.total_hits);
        try std.testing.expectEqualStrings("7", counts.aggregation_results[0].value_json.?);

        var zero_meta = query_api.QueryResponseMeta{};
        defer zero_meta.deinit(a);
        var zero_page = try routes.executeRankedCohort(a, &.{ 21, 34 }, vector_count, &zero_pins, &zero_meta);
        defer zero_page.deinit();
        try std.testing.expectEqual(2, zero_meta.shard_reads.len);
        try std.testing.expectEqual(0, zero_page.hits.len);
        try std.testing.expectEqual(0, zero_page.total_hits);
        try std.testing.expectEqualStrings("0", zero_meta.aggregation_results[0].value_json.?);

        var single_meta = query_api.QueryResponseMeta{};
        defer single_meta.deinit(a);
        var single_page = try routes.executeRankedCohort(a, &.{ 21, 34 }, single, &single_pins, &single_meta);
        defer single_page.deinit();
        try std.testing.expectEqual(2, single_meta.shard_reads.len);
        try std.testing.expectEqualStrings("2", single_meta.aggregation_results[0].value_json.?);
        try std.testing.expectEqual(1, single_page.hits.len);
        try std.testing.expectEqualStrings("x", single_page.hits[0].id);
        try std.testing.expectEqualStrings("{\"body\":\"archive archive\"}", single_page.hits[0].stored_data.?);

        var vector_meta = query_api.QueryResponseMeta{};
        defer vector_meta.deinit(a);
        var vector_page = try routes.executeRankedCohort(a, &.{ 21, 34 }, vectors, &vector_pins, &vector_meta);
        defer vector_page.deinit();
        try std.testing.expectEqual(2, vector_meta.shard_reads.len);
        try std.testing.expectEqualStrings("3", vector_meta.aggregation_results[0].value_json.?);
        try std.testing.expectEqual(1, vector_page.hits.len);
        try std.testing.expectEqualStrings("a", vector_page.hits[0].id);
        try std.testing.expectEqualStrings("{\"body\":\"archive\"}", vector_page.hits[0].stored_data.?);
    }
}

test "retained read client search cohort rejects remounted group despite unchanged term and advancing quorum" {
    const Barrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
    const original: Barrier.FrozenProof = .{ .incarnation = 5, .term = 9, .applied_index = 20, .local_mount = 7 };
    const current: Barrier.CompletedPrefix = .{ .incarnation = 5, .term = 9, .minimum_index = 20, .replica_epoch = 7 };
    const later = (try current.qualify(5, 7, 9, true, 21, 22)).?;
    try original.validateRetained(later);
    var changed = current;
    changed.replica_epoch = 8;
    const replaced = (try changed.qualify(5, 8, 9, true, 21, 22)).?;
    try std.testing.expectError(error.NotLeader, original.validateRetained(replaced));
    try std.testing.expectError(error.NotLeader, original.requireMount(null));
}

test "retained read client search cohort rejects a rewound quorum and allows newer retained completions" {
    const Barrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
    const proof: Barrier.FrozenProof = .{ .incarnation = 5, .term = 9, .applied_index = 20, .local_mount = 7 };
    try proof.validate(5, 9, true, 20);
    try std.testing.expectError(error.ReadUnavailable, proof.validate(5, 9, true, 19));
    try std.testing.expectError(error.ReadUnavailable, proof.validate(5, 9, true, 21));
    try std.testing.expectError(error.NotLeader, proof.validate(5, 10, true, 20));
    const prefix: Barrier.CompletedPrefix = .{ .incarnation = 5, .term = 9, .minimum_index = 20, .replica_epoch = 7 };
    try std.testing.expectError(error.ReadUnavailable, prefix.qualify(5, 7, 9, true, 19, 22));
    try std.testing.expect(try prefix.qualify(5, 7, 9, true, 21, 20) == null);
    try proof.validateRetained((try prefix.qualify(5, 7, 9, true, 21, 22)).?);
}

test "retained read client search cohort physical interval rejects an advancing control entry" {
    const Barrier = @import("../raft/read_gate.zig").ReadSafetyBarrier;
    const Probe = struct {
        current: Barrier.FrozenProof,
        expected: Barrier.Position = .unchanged,
        fn wait(_: *anyopaque, _: u64, _: []const u8) anyerror!void {
            return error.UnexpectedCall;
        }
        fn certify(raw: *anyopaque, _: u64, _: u64, _: u64, position: Barrier.Position, _: ?u64, _: db_mod.types.CancellationToken) anyerror!Barrier.FrozenProof {
            const probe: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expectEqual(probe.expected, position);
            return probe.current;
        }
    };
    const captured = Barrier.FrozenProof{ .incarnation = 5, .term = 9, .applied_index = 20, .local_mount = 7 };
    var probe = Probe{ .current = captured };
    const barrier = Barrier{ .ptr = &probe, .vtable = &.{ .wait_read_safe = Probe.wait, .certify_completed_prefix = Probe.certify } };
    try barrier.validateRetainedPosition(1, captured, null, .none, .unchanged);
    probe.current.applied_index += 1;
    probe.expected = .prefix;
    try barrier.validateRetainedProof(1, captured, null, .none);
    probe.expected = .unchanged;
    try std.testing.expectError(error.Backpressured, barrier.validateRetainedPosition(1, captured, null, .none, .unchanged));
    probe.current.local_mount = 8;
    try std.testing.expectError(error.NotLeader, barrier.validateRetainedPosition(1, captured, null, .none, .unchanged));
}
