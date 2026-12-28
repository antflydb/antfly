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

//! A guarded receiver can be cancelled after any number of adopted proofs.
//! The first rollback contracts ownership and restores the maintained base
//! cardinality. Finish retiring donor outcomes and work before publishing
//! the terminal receipt. Each ordered rollback advances one deterministic
//! page, independent of local completion, wall time, and physical ordinals.
const std = @import("std");
const Allocator = std.mem.Allocator;
const Store = @import("../docstore.zig").DocStore;
const commit = @import("../commit_participant.zig");
const keys = @import("../internal_keys.zig");
const merge = @import("merge_state.zig");
const ranges = @import("range_state.zig");
const pages = @import("merge_page_contract.zig");
const types = @import("types.zig");
const publication = @import("artifact_publication.zig");
const inventory = @import("artifact_inventory.zig");
const Layout = @import("artifact_coverage_layout.zig").Layout;
const obligations = @import("artifact_producer_obligations.zig");
const cursor_key = "\x00\x00__metadata__:raftmerge:coverage-rollback";
const max_docs = 64;
const max_bytes = 64 * 1024;

pub const Page = struct {
    arena: std.heap.ArenaAllocator,
    layout: Layout,
    authority: publication.Authority,
    transition_id: u64,
    attempt: @FieldType(merge.State, "copy_attempt"),
    documents: []const []const u8,
    previous: ?[]const u8,
    next: ?[]const u8,
    copied: bool,

    pub fn deinit(self: *@This()) void {
        self.layout.deinit();
        self.arena.deinit();
        self.* = undefined;
    }

    pub fn participant(self: *@This()) commit.Participant {
        return .{ .ptr = self, .reset = reset, .observe = observe, .stage = stage };
    }

    fn reset(_: *anyopaque) void {}
    fn observe(_: *anyopaque, _: []const u8, _: ?[]const u8) void {}

    fn stage(ptr: *anyopaque, view: commit.View, _: []const u8) anyerror!void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        try self.apply(view);
    }

    fn apply(self: *const @This(), txn: anytype) !void {
        const alloc = self.arena.child_allocator;
        const active = (try publication.authority(txn)) orelse return error.ArtifactCatalogDrift;
        if (!std.meta.eql(active, self.authority)) return error.ArtifactCatalogDrift;
        var state = try merge.decodeAlloc(alloc, try txn.get(merge.key));
        defer state.deinit(alloc);
        const expected: merge.Phase = if (self.next != null) .rolling_back else .rolled_back;
        if (state.phase != expected or state.transition_id != self.transition_id or !std.meta.eql(state.copy_attempt, self.attempt))
            return error.MergeCopyFenced;
        const owned = try ranges.decodeRangeBorrowed(try txn.get(ranges.range_key));
        if (!std.mem.eql(u8, owned.start, state.receiver_base_range.start) or !std.mem.eql(u8, owned.end, state.receiver_base_range.end))
            return error.MergeRangeStateMismatch;
        const persisted = try cursorValue(txn);
        if (self.previous) |previous| {
            if (!std.mem.eql(u8, previous, persisted orelse return error.MergeCopyFenced)) return error.MergeCopyFenced;
        } else if (persisted != null) return error.MergeCopyFenced;

        const merged = state.merged_range orelse return error.InvalidMergeState;
        for (self.documents) |document| {
            if (!merged.contains(document) or state.receiver_base_range.contains(document)) return error.MergeRangeStateMismatch;
            // A pre-copy cleanup may still see retained identities from an
            // earlier split. Their historical markers never contributed to
            // this range's totals. No guarded output can precede row copy.
            if (self.copied) try self.layout.retire(alloc, txn, document);
            try obligations.withdrawRetained(alloc, txn, active, document);
        }
        if (self.next) |next| {
            try txn.put(cursor_key, next);
        } else if (self.previous != null) try txn.delete(cursor_key);
    }
};

fn cursorValue(txn: anytype) !?[]const u8 {
    return txn.get(cursor_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

pub fn prepare(alloc: Allocator, store: *Store, current: merge.State) !?Page {
    var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
    defer read.abort();
    const raw = read.get(pages.key) catch |err| switch (err) {
        error.NotFound => {
            if (current.phase == .rolling_back) return error.MergePageSourceMissing;
            return null;
        },
        else => return err,
    };
    var parsed = try pages.decode(alloc, raw);
    defer parsed.deinit();
    const progress = parsed.value;
    if (progress.transition_id != current.transition_id or !std.meta.eql(progress.attempt, current.copy_attempt)) {
        if (current.phase == .rolling_back) return error.MergeCopyFenced;
        return null;
    }
    const source = progress.source;
    if (!source.provenance_required or source.integrity != null or source.dag_enrollment != null or
        source.artifact_catalog == null or source.artifact_catalog.?.effect_protocol < 17) return null;
    const catalogs = try inventory.catalogs(&read);
    if (catalogs.enrichments.len == 0) return null;
    const configs = try @import("catalog/index_manager.zig").deserializeCatalog(alloc, catalogs.indexes);
    defer types.freeIndexConfigs(alloc, configs);
    if (!try @import("guarded_vector_merge.zig").supports(alloc, configs, catalogs.enrichments)) return null;
    const active = (try publication.authority(&read)) orelse return error.ArtifactCatalogDrift;
    if (!std.mem.eql(u8, &active.catalog_digest, &catalogs.digest())) return error.ArtifactCatalogDrift;
    return try collect(alloc, &read, current, active, catalogs, progress.phase != .cleanup);
}

fn collect(alloc: Allocator, read: anytype, current: merge.State, active: publication.Authority, catalogs: inventory.Catalogs, copied: bool) !Page {
    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const scratch = arena.allocator();
    const base = current.receiver_base_range;
    const merged = current.merged_range orelse return error.InvalidMergeState;
    const left = !std.mem.eql(u8, merged.start, base.start);
    if (left != std.mem.eql(u8, merged.end, base.end)) return error.MergeRangeStateMismatch;
    const donor: types.ByteRange = if (left) .{ .start = merged.start, .end = base.start } else .{ .start = base.end, .end = merged.end };
    const previous = if (try cursorValue(read)) |value| try scratch.dupe(u8, value) else null;
    if ((previous != null) != (current.phase == .rolling_back)) return error.InvalidMergeState;

    // The forward map persists on tombstone. Iterate logical keys only,
    // including work without a terminal outcome, never physical row bodies.
    const lower = try keys.identityDocToOrdinalKeyAlloc(scratch, donor.start);
    const upper: []const u8 = if (donor.end.len != 0) try keys.identityDocToOrdinalKeyAlloc(scratch, donor.end) else &[_]u8{ keys.identity_namespace, keys.identity_doc_to_ordinal_kind + 1 };
    if (previous) |after| {
        if (std.mem.order(u8, after, lower) == .lt or std.mem.order(u8, after, upper) != .lt) return error.InvalidMergeState;
    }
    var cursor = try read.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setUpperBound(upper);
    var row = try cursor.seekAtOrAfter(previous orelse lower);
    if (previous) |after| {
        if (row == null or !std.mem.eql(u8, row.?.key, after)) return error.InvalidMergeState;
        row = try cursor.next();
    }
    var documents: std.ArrayList([]const u8) = .empty;
    var bytes: usize = 0;
    var more = false;
    while (row) |item| : (row = try cursor.next()) {
        if (std.mem.order(u8, item.key, upper) != .lt) break;
        if (documents.items.len == max_docs or (documents.items.len != 0 and item.key.len > max_bytes -| bytes)) {
            more = true;
            break;
        }
        if (item.key.len < 4 or keys.findComponentTerminator(item.key, 2) != item.key.len - 2 or item.value.len != 4)
            return error.InvalidDocIdentity;
        const doc = try keys.decodeBodyAlloc(scratch, item.key[2 .. item.key.len - 2]);
        if (!donor.contains(doc)) return error.MergeRangeStateMismatch;
        try documents.append(scratch, doc);
        bytes +|= item.key.len;
    }
    const next = if (more) try keys.identityDocToOrdinalKeyAlloc(scratch, documents.items[documents.items.len - 1]) else null;
    const layout = try Layout.prepare(alloc, catalogs, active);
    return .{
        .arena = arena,
        .layout = layout,
        .authority = active,
        .transition_id = current.transition_id,
        .attempt = current.copy_attempt,
        .documents = documents.items,
        .previous = previous,
        .next = next,
        .copied = copied,
    };
}

test "ordered artifact inventory guarded rollback resumes pending and terminal withdrawals at the donor boundary" {
    const a = std.testing.allocator;
    const epoch = @import("artifact_coverage_epoch.zig");
    var dir = try @import("../../common/test_directory.zig").TestDirectory.init("guarded-rollback");
    defer dir.cleanup();
    const path = dir.path();
    const catalogs: inventory.Catalogs = .{ .indexes = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00\x01\x00\x00\x00g\x01\x02\x00\x00\x00{}\x09\x00\x00\x00\x00\x00\x00\x00" };
    const active: publication.Authority = .{ .namespace = @splat(1), .epoch = 7, .catalog_digest = catalogs.digest() };
    var state: merge.State = .{ .phase = .accepting, .transition_id = 1, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_range = .{ .start = "n", .end = "z" }, .merged_range = .{ .start = "a", .end = "z" }, .copy_attempt = .{ .donor_term = 4, .sequence = 1 } };
    const contracted = try ranges.encodeRangeAlloc(a, state.receiver_base_range);
    defer a.free(contracted);
    {
        var store = try Store.open(a, path, .{});
        defer store.close();
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try publication.stageAuthority(&txn, .{ .mode = .activate, .namespace = active.namespace, .authority_epoch = active.epoch, .catalog_digest = active.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        try obligations.begin(a, &txn, active);
        for (Layout.outcomes) |tag| {
            const key = try epoch.counter(a, active, "g", 9, tag);
            defer a.free(key);
            try txn.put(key, &@as([8]u8, @splat(0)));
        }
        // One surviving base source and more than one cancellation page.
        for (0..max_docs + 2) |i| {
            const id = [_]u8{ 'a', 0, @intCast(i) };
            const document: []const u8 = if (i == max_docs + 1) "n" else &id;
            const forward = try keys.identityDocToOrdinalKeyAlloc(a, document);
            defer a.free(forward);
            var ordinal: [4]u8 = undefined;
            std.mem.writeInt(u32, &ordinal, @intCast(i + 1), .big);
            try txn.put(forward, &ordinal);
            try std.testing.expect(try obligations.mark(a, &txn, active, document, null));
            if (i == max_docs or i == 3) continue;
            try publication.stageCoverageForSources(a, &txn, active, &.{}, &.{}, &.{.{
                .index_name = "g",
                .generation = 9,
                .document_key = document,
                .outcome = switch (i) {
                    1 => .skipped,
                    2 => .terminal_failed,
                    else => .produced,
                },
            }});
        }
        try txn.commit();
    }
    for (0..2) |step| {
        var store = try Store.open(a, path, .{});
        defer store.close();
        var page = blk: {
            var read = try store.beginReadTxn();
            defer read.abort();
            break :blk try collect(a, &read, state, active, catalogs, true);
        };
        defer page.deinit();
        try std.testing.expectEqual(step == 0, page.next != null);
        try std.testing.expectEqual(@as(usize, if (step == 0) max_docs else 1), page.documents.len);
        state.phase = if (page.next != null) .rolling_back else .rolled_back;
        var encoded: std.ArrayListUnmanaged(u8) = .empty;
        defer encoded.deinit(a);
        try merge.encode(&encoded, a, state);
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(merge.key, encoded.items);
        try txn.put(ranges.range_key, contracted);
        try std.testing.expectError(error.MergeRangeStateMismatch, obligations.withdrawRetained(a, &txn, active, "n"));
        try page.apply(&txn);
        try std.testing.expectEqual(@as(u64, @intCast(2 - step)), (try obligations.loadMetadata(&txn)).?.pending_documents);
        try std.testing.expect((try obligations.lookupWork(a, &txn, active, "n")) != null);
        try std.testing.expect(!try obligations.mark(a, &txn, active, "a\x00\x00", null));
        for (Layout.outcomes, [_]u64{ 1, 0, 0 }) |tag, expected| {
            const key = try epoch.counter(a, active, "g", 9, tag);
            defer a.free(key);
            try std.testing.expectEqual(expected, try keys.decodeDerivedCoverageOutcomeCount(try txn.get(key)));
        }
        try std.testing.expectEqual(step == 0, (try cursorValue(&txn)) != null);
        try txn.commit();
    }
}
