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
        var decoded = journal.decodeRecord(arena, raw) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        defer decoded.deinit();
        const rec = decoded.record;
        if (rec.version != 1 or rec.sequence != seq) return null;
        for ([_][]const []const u8{ rec.deleted_doc_keys, rec.overwritten_doc_keys, rec.changed_doc_keys }, 0..) |list, kind| {
            for (list) |id| {
                try control.check();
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
    for ([_]journal.Record{
        .{ .sequence = 1, .changed_doc_keys = &.{"old"}, .target_hints = &.{.algebraic} },
        .{ .sequence = 2, .changed_doc_keys = &.{ "old", "new" }, .overwritten_doc_keys = &.{"old"}, .target_hints = &.{.algebraic} },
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
