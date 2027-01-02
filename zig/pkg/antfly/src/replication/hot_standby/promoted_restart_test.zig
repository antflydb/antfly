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
const t = std.testing;
const local = @import("antfly_local_sources");
const primary_mod = @import("primary.zig");
const standby_mod = @import("standby.zig");
const slot_store = @import("../../storage/hot_standby/slot_store.zig");
const Primary = primary_mod.Primary;
const Standby = standby_mod.Standby;

const original: standby_mod.Identity = .{ .cluster_id = 100, .timeline_id = 1, .epoch = 1 };
const promoted: standby_mod.Identity = .{ .cluster_id = 100, .timeline_id = 2, .epoch = 3 };
const switch_lsn: u64 = 16;
const seed = "{\"seed\":15}";
const slot_name = "replacement";

fn unexpectedApply(_: *anyopaque, _: local.storage_db_replication_record.RecordView) anyerror!void {
    return error.UnexpectedStandbyApply;
}

fn expectAdopted(standby: *Standby, tail: u64) !standby_mod.PromotionHandoff {
    try standby.verifyBootstrapCheckpoint(switch_lsn - 1, seed);
    const snapshot: standby_mod.Snapshot = .{
        .identity = promoted,
        .progress = .{ .received_lsn = switch_lsn, .applied_lsn = switch_lsn, .safe_read_lsn = switch_lsn },
    };
    try t.expectEqualDeep(snapshot, standby.snapshot());
    const handoff = try standby.promotedPrimaryHandoff();
    try t.expectEqualDeep(promoted, handoff.identity);
    try t.expectEqual(switch_lsn, handoff.switch_lsn);
    try t.expectEqual(switch_lsn + 1, handoff.next_lsn);

    // A restarted receiver must never replay the primary's own writes,
    // accept a suffix from another upstream, or publish another switch.
    try t.expectError(error.StandbyAlreadyPromoted, standby.receive(.{
        .kind = .batch_mutation,
        .cluster_id = promoted.cluster_id,
        .timeline_id = promoted.timeline_id,
        .epoch = promoted.epoch,
        .lsn = tail + 1,
        .previous_lsn = tail,
        .payload = "foreign",
    }));
    var ctx: u8 = 0;
    try t.expectError(error.StandbyAlreadyPromoted, standby.applyAvailable(&ctx, unexpectedApply));
    try t.expectError(error.StandbyAlreadyPromoted, standby.promote(.{
        .new_timeline_id = 3,
        .new_epoch = 4,
        .required_lsn = switch_lsn,
        .fencing_confirmed = true,
    }));
    try t.expectEqualDeep(snapshot, standby.snapshot());
    try t.expectEqualDeep(handoff, try standby.promotedPrimaryHandoff());
    return handoff;
}

fn exerciseRestart(encrypted: bool) !void {
    const a = t.allocator;
    var tmp = t.tmpDir(.{});
    defer tmp.cleanup();
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const root = try tmp.dir.realPathFileAlloc(t.io, ".", scratch);
    const log = try std.fmt.allocPrintSentinel(scratch, "{s}/log", .{root}, 0);
    const progress = try std.fmt.allocPrintSentinel(scratch, "{s}/progress", .{root}, 0);
    const slots = try std.fmt.allocPrintSentinel(scratch, "{s}/slots", .{root}, 0);
    const alternate = try std.fmt.allocPrintSentinel(scratch, "{s}/alternate", .{root}, 0);
    var receiver: standby_mod.OpenOptions = .{};
    var options: primary_mod.OpenOptions = .{};
    if (encrypted) {
        try tmp.dir.writeFile(t.io, .{ .sub_path = "before.json", .data =
            \\{"active":"before","keys":[{"id":"before","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
        });
        const ring = try tmp.dir.realPathFileAlloc(t.io, "before.json", scratch);
        receiver.receive_log_options.wal_options.directory_keyring = .{ .keyring_path = ring, .owner = "log" };
        receiver.progress_wal_options.directory_keyring = .{ .keyring_path = ring, .owner = "progress" };
        options.replication_log_options = receiver.receive_log_options;
        options.slot_store_options.wal_options.directory_keyring = .{ .keyring_path = ring, .owner = "slots" };
    }

    const initial = adopt: {
        var standby = try Standby.open(a, log.ptr, progress.ptr, original, receiver);
        defer standby.close();
        try standby.bootstrapCheckpoint(switch_lsn - 1, seed);
        const result = try standby.promote(.{
            .new_timeline_id = promoted.timeline_id,
            .new_epoch = promoted.epoch,
            .required_lsn = switch_lsn - 1,
            .fencing_confirmed = true,
        });
        try t.expectEqual(switch_lsn, result.switch_lsn);
        const handoff = try standby.promotedPrimaryHandoff();
        var primary = try Primary.adoptPromotedStandby(a, &standby, slots.ptr, handoff, options);
        defer primary.close();
        try primary.createSlot(slot_name, switch_lsn);
        try t.expectEqual(encrypted, primary.log.directory_store_id != null);
        try t.expectEqual(encrypted, primary.slots.directory_store_id != null);
        if (encrypted) {
            // Same owner, key, timeline and slot contents, different store.
            var other = try slot_store.SlotStore.open(a, alternate.ptr, options.slot_store_options);
            defer other.close();
            try other.createOrUpdate(primary.slot(slot_name).?);
            try t.expect(!std.meta.eql(primary.slots.directory_store_id, other.directory_store_id));
            receiver.receive_log_options.wal_options.directory_keyring.?.create_if_missing = false;
            receiver.progress_wal_options.directory_keyring.?.create_if_missing = false;
            options.replication_log_options = receiver.receive_log_options;
            options.slot_store_options.wal_options.directory_keyring.?.create_if_missing = false;
        }

        // A whole-instance primary logs both global and table-scoped records.
        try t.expectEqual(17, try primary.append(.{ .kind = .metadata_mutation, .payload = "catalog" }));
        try t.expectEqual(18, try primary.append(.{ .shard_id = 10, .table_id = 20, .payload = "left" }));
        try t.expectEqual(19, try primary.append(.{ .payload = "ordinary" }));
        try t.expectEqual(20, try primary.append(.{ .shard_id = 11, .table_id = 21, .payload = "right" }));
        break :adopt .{
            .log_id = primary.log.directory_store_id,
            .slots_id = primary.slots.directory_store_id,
            .entries = try primary.streamFrom(scratch, slot_name, switch_lsn),
        };
    };

    var retained = initial.entries;
    for ([_]u64{ 20, 21 }) |tail| {
        if (encrypted and tail == 21) {
            // The second restart has only the replacement wrapping key.
            try tmp.dir.writeFile(t.io, .{ .sub_path = "after.json", .data =
                \\{"active":"after","keys":[{"id":"after","key":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"}]}
            });
            const ring = try tmp.dir.realPathFileAlloc(t.io, "after.json", scratch);
            var before: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = t.io, .path = receiver.progress_wal_options.directory_keyring.?.keyring_path };
            var after: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = t.io, .path = ring };
            for ([_][:0]const u8{ log, progress, slots }, [_][]const u8{ "log", "progress", "slots" }) |path, owner| {
                try local.storage_lsm_backend.Backend.rewrapClosedDirectoryKeyTo(a, path, .{ .io = t.io, .owner = owner, .provider = before.provider() }, after.provider(), "after");
            }
            receiver.receive_log_options.wal_options.directory_keyring.?.keyring_path = ring;
            receiver.progress_wal_options.directory_keyring.?.keyring_path = ring;
            options.replication_log_options = receiver.receive_log_options;
            options.slot_store_options.wal_options.directory_keyring.?.keyring_path = ring;
        }

        var standby = try Standby.open(a, log.ptr, progress.ptr, original, receiver);
        defer standby.close();
        const handoff = try expectAdopted(&standby, tail);
        try t.expectEqualDeep(initial.log_id, handoff.receive_store_id);
        if (encrypted and tail == 20) {
            try t.expectError(error.PromotedLogMismatch, Primary.adoptPromotedStandby(a, &standby, alternate.ptr, handoff, options));
            try t.expectEqualDeep(handoff, try standby.promotedPrimaryHandoff());
        }
        var primary = try Primary.adoptPromotedStandby(a, &standby, slots.ptr, handoff, options);
        defer primary.close();
        try t.expectEqualDeep(promoted, primary.identity);
        try t.expectEqualDeep(initial.log_id, primary.log.directory_store_id);
        try t.expectEqualDeep(initial.slots_id, primary.slots.directory_store_id);
        try t.expectEqual(tail, primary.lastLsn());
        try t.expectEqual(tail + 1, primary.nextLsn());
        try t.expectEqual(switch_lsn, primary.slot(slot_name).?.restart_lsn);
        const entries = try primary.streamFrom(scratch, slot_name, switch_lsn);
        try t.expectEqual(tail - switch_lsn + 1, entries.len);
        try t.expectEqual(retained.len, entries.len);
        for (retained, entries) |previous, current| {
            try t.expectEqual(previous.wal_lsn, current.wal_lsn);
            try t.expectEqualSlices(u8, previous.encoded, current.encoded);
        }
        const payload: []const u8 = if (tail == 20) "first restart" else "second restart";
        try t.expectEqual(tail + 1, try primary.append(.{ .payload = payload }));
        retained = try primary.streamFrom(scratch, slot_name, switch_lsn);
        try t.expectEqual(entries.len + 1, retained.len);
        const appended = retained[retained.len - 1].record;
        try t.expectEqual(tail, appended.previous_lsn);
        try t.expectEqualStrings(payload, appended.payload);
    }
}

test "storage.hot_standby adopted primary preserves its WAL suffix across receiver restarts" {
    try exerciseRestart(false);
}

test "storage.hot_standby adopted primary rejects a substituted slot store and restarts after rewrap" {
    try exerciseRestart(true);
}
