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

//! Bounded gap between a pinned projection and its pinned primary rows.
//! A missing record invalidates the optimization, never the statement.
const std = @import("std");
const DocStore = @import("../docstore.zig").DocStore;
const journal = @import("derived/change_journal.zig");
const keys = @import("../internal_keys.zig");
const Control = @import("../../search/query.zig").ExecutionControl;

pub const max_records = 64;
const State = struct { inserted: bool, deleted: bool };
pub const Gap = struct {
    touched: std.StringHashMapUnmanaged(State) = .empty,
    remaining: usize = 4 * 1024 * 1024,
};

// arena owns the map and keys. Only the first mutation can establish
// absence at the base. Only the last determines expected primary presence.
pub fn collect(arena: std.mem.Allocator, txn: *DocStore.Txn, after: u64, through: u64, control: Control) !?Gap {
    try control.check();
    if (after >= through or through - after > max_records) return null;
    if (try DocStore.replayHintRecordBetweenAtCut(txn, .algebraic, after, through) == null) return null;
    var gap = Gap{};
    // The decoder trims descriptor lists as records shrink. Reuse the
    // scratch pages even when small and large publications alternate.
    var scratch = std.heap.ArenaAllocator.init(arena);
    defer scratch.deinit();
    const temp = scratch.allocator();
    var seq = after;
    while (seq < through) {
        try control.check();
        seq += 1;
        const raw = txn.get(&keys.replayEntryKey(keys.replay_all_kind, seq)) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (raw.len > gap.remaining) return null;
        gap.remaining -= raw.len;
        // Borrow document keys only until the next lookup. The selected
        // decoder validates skipped artifact lists as well. Only first-seen
        // keys escape the iteration, via the owned copy below.
        defer _ = scratch.reset(.retain_capacity);
        var lists: journal.BorrowedBinaryRecordScratch = .{};
        defer lists.deinit(temp);
        var legacy: ?journal.DecodedRecord = null;
        defer if (legacy) |*decoded| decoded.deinit();
        const rec = if (journal.looksLikeBinaryRecord(raw))
            journal.decodeBinaryRecordBorrowedScratchSelected(temp, raw, &lists, .{ .changed_artifact_keys = false, .exclude_document_units = true }) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            }
        else json: {
            legacy = journal.decodeRecord(temp, raw) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return null,
            };
            break :json legacy.?.record;
        };
        if (rec.version != 1 or rec.sequence != seq) return null;
        for ([_][]const []const u8{ rec.deleted_doc_keys, rec.overwritten_doc_keys, rec.changed_doc_keys }, 0..) |list, kind| {
            for (list) |id| {
                try control.check();
                // The all-lane record also feeds text replay. Mirror the
                // algebraic projection for legacy JSON, just as the binary
                // decoder does above, before charging the primary-key cap.
                if (legacy != null and kind == 2 and keys.isDocumentUnitArtifactRecordKey(id)) continue;
                const slot = try gap.touched.getOrPut(arena, id);
                if (!slot.found_existing) {
                    if (gap.touched.count() > 1024) return null;
                    slot.key_ptr.* = try arena.dupe(u8, id);
                    slot.value_ptr.* = .{ .inserted = kind == 2, .deleted = kind == 0 };
                } else if (kind != 1) slot.value_ptr.deleted = kind == 0;
            }
        }
    }
    return gap;
}

test "time series pinned delta coalesces changes and rejects incomplete coverage" {
    const a = std.testing.allocator;
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const unit = try keys.documentUnitArtifactKeyAlloc(tmp, "new", "pages", "page:000001");
    for ([_]journal.Record{
        .{ .sequence = 1, .changed_doc_keys = &.{"old"}, .target_hints = &.{.algebraic} },
        .{ .sequence = 2, .changed_doc_keys = &.{ "old", unit, "new" }, .overwritten_doc_keys = &.{"old"}, .target_hints = &.{.algebraic} },
        .{ .sequence = 3, .changed_doc_keys = &.{"new"}, .overwritten_doc_keys = &.{"new"}, .deleted_doc_keys = &.{"old"}, .target_hints = &.{.algebraic} },
    }) |rec| try store.appendReplayOpaque(a, rec.sequence, try journal.encodeRecord(tmp, rec));
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try store.appendReplayOpaque(a, 4, try journal.encodeRecord(tmp, .{ .sequence = 4, .deleted_doc_keys = &.{"new"}, .target_hints = &.{.algebraic} }));
    const gap = (try collect(tmp, &txn, 1, 3, .{})) orelse return error.MissingCoverage;
    try std.testing.expectEqual(2, gap.touched.count());
    try std.testing.expectEqual(State{ .inserted = false, .deleted = true }, gap.touched.get("old").?);
    try std.testing.expectEqual(State{ .inserted = true, .deleted = false }, gap.touched.get("new").?);
    try std.testing.expect(try collect(tmp, &txn, 1, 4, .{}) == null);
    try std.testing.expect(try collect(tmp, &txn, 1, 67, .{}) == null);
}

test "time series pinned pending delta reuses document descriptors over a full window of replacements" {
    const a = std.testing.allocator;
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    // The busiest skewed owner alternates 12 and 60 overwrites. Copying
    // the repeated key lists or ignored artifacts exceeds the scratch cap.
    var ids: [60][]const u8 = undefined;
    for (&ids, 0..) |*id, i| id.* = try std.fmt.allocPrint(tmp, "row-{d}", .{i});
    const artifacts = try tmp.alloc([]const u8, 4096);
    @memset(artifacts, "ignored");
    for (1..max_records + 1) |seq| {
        const count: usize = if (seq % 2 == 1) 12 else ids.len;
        const changed = ids[0..count];
        const raw = try journal.encodeRecord(tmp, .{
            .sequence = seq,
            .changed_doc_keys = changed,
            .overwritten_doc_keys = changed,
            .changed_artifact_keys = if (seq == max_records) artifacts else &.{},
            .target_hints = &.{ .algebraic, .full_text },
        });
        try store.appendReplayOpaque(a, seq, raw);
    }
    var buffer: [32 * 1024]u8 = undefined;
    var bounded = std.heap.FixedBufferAllocator.init(&buffer);
    const gap = pinned: {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        break :pinned (try collect(bounded.allocator(), &txn, 0, max_records, .{})) orelse return error.MissingCoverage;
    };
    try std.testing.expectEqual(ids.len, gap.touched.count());
    for (ids) |id| try std.testing.expectEqual(State{ .inserted = false, .deleted = false }, gap.touched.get(id).?);
}

test "time series pinned pending delta accepts legacy rows and rejects corrupt skipped artifacts" {
    const a = std.testing.allocator;
    var backend = @import("../lsm_backend.zig").Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const tmp = arena.allocator();
    const unit = try keys.documentUnitArtifactKeyAlloc(tmp, "insert", "pages", "page:000001");
    try store.appendReplayOpaque(a, 1, try std.json.Stringify.valueAlloc(tmp, journal.Record{
        .sequence = 1,
        .changed_doc_keys = &.{ "insert", unit },
        .target_hints = &.{.algebraic},
    }, .{}));
    const raw = try journal.encodeRecord(tmp, .{
        .sequence = 2,
        .deleted_doc_keys = &.{"insert"},
        .changed_artifact_keys = &.{"artifact"},
        .target_hints = &.{.algebraic},
    });
    try store.appendReplayOpaque(a, 2, raw);
    var original = try store.beginReadTxn();
    defer original.abort();
    const trailing = try std.mem.concat(tmp, u8, &.{ raw, "x" });
    for ([_][]const u8{ raw[0 .. raw.len - 1], trailing }) |corrupt| {
        try store.put(&keys.replayEntryKey(keys.replay_all_kind, 2), corrupt);
        var txn = try store.beginReadTxn();
        defer txn.abort();
        try std.testing.expect(try collect(tmp, &txn, 0, 2, .{}) == null);
    }
    const gap = (try collect(tmp, &original, 0, 2, .{})) orelse return error.MissingCoverage;
    try std.testing.expectEqual(1, gap.touched.count());
    try std.testing.expectEqual(State{ .inserted = true, .deleted = true }, gap.touched.get("insert").?);
}
