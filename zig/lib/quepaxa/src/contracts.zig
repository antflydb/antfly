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

// SPDX-License-Identifier: Apache-2.0

const std = @import("std");
const qp = @import("root.zig");
const id: qp.SlotId = .{ .group = 1, .configuration = 7, .index = 11 };
const Q = qp.Slot(u64, 5);

// Inject loss of the sync acknowledgment after the WAL accepted an append.
const TestWal = struct {
    rows: std.ArrayList([]u8) = .empty,
    fail_sync: bool = false,
    hole: ?u64 = null,

    pub fn lastLsn(self: *TestWal) u64 {
        return self.rows.items.len;
    }
    pub fn readAt(self: *TestWal, a: std.mem.Allocator, lsn: u64) !?struct { lsn: u64, data: []u8 } {
        if (self.hole == lsn) return null;
        return .{ .lsn = lsn, .data = try a.dupe(u8, self.rows.items[lsn - 1]) };
    }
    pub fn append(self: *TestWal, data: []const u8) !u64 {
        const a = std.testing.allocator;
        const owned = try a.dupe(u8, data);
        errdefer a.free(owned);
        try self.rows.append(a, owned);
        return self.rows.items.len;
    }
    pub fn sync(self: *TestWal, _: bool) !void {
        if (self.fail_sync) return error.SyncFailure;
    }
    fn deinit(self: *TestWal) void {
        for (self.rows.items) |r| std.testing.allocator.free(r);
        self.rows.deinit(std.testing.allocator);
    }
};
const Store = qp.WalStore(u64, 5, TestWal);

test "quorum counts distinct members of the current slot and step" {
    var wal = TestWal{};
    defer wal.deinit();
    var s = try Store.open(std.testing.allocator, &wal, 1);
    defer s.deinit();
    var p = try Q.Proposer.init(id, 0, 42, &s);
    var rng = std.Random.DefaultPrng.init(5);
    const req = try p.request(0, rng.random());
    const reply = try Q.Recorder.record(id, req, &s);
    for (1..5) |peer| _ = try p.request(peer, rng.random());
    var other = reply;
    other.slot.configuration += 1;
    try std.testing.expectError(error.WrongSlot, p.receive(1, other));
    try std.testing.expectError(error.UnknownVoter, p.receive(5, reply));
    try std.testing.expect((try p.receive(0, reply)) == .wait);
    try std.testing.expect((try p.receive(0, reply)) == .wait);
    try std.testing.expect((try p.receive(1, reply)) == .wait);
    try std.testing.expectEqual(@as(u64, 42), (try p.receive(2, reply)).decide);
    try std.testing.expect((try p.receive(3, reply)) == .wait);
    try std.testing.expectError(error.AlreadyDecided, p.request(1, rng.random()));
}

test "retransmission is stable and does not create a second durable transition" {
    var wal = TestWal{};
    defer wal.deinit();
    var s = try Store.open(std.testing.allocator, &wal, 1);
    defer s.deinit();
    var p = try Q.Proposer.init(id, 1, 12, &s);
    var rng = std.Random.DefaultPrng.init(13);
    const first = try p.request(2, rng.random());
    const retry = try p.request(2, rng.random());
    try std.testing.expectEqualDeep(first, retry);
    const reply = try Q.Recorder.record(id, first, &s);
    try std.testing.expectEqualDeep(reply, try Q.Recorder.record(id, retry, &s));
    try std.testing.expectEqual(@as(u64, 1), wal.lastLsn());
    var skipped = first;
    skipped.step += 3;
    const advanced = try Q.Recorder.record(id, skipped, &s);
    try std.testing.expectEqualDeep(Q.Proposal{}, advanced.previous);
    const caught_up = try Q.Recorder.record(id, first, &s);
    try std.testing.expectEqual(skipped.step, caught_up.step);
    try std.testing.expectEqual(@as(u64, 2), wal.lastLsn());
}

test "ambiguous persistence prevents later replies until durable state is recovered" {
    var wal = TestWal{};
    defer wal.deinit();
    const a = std.testing.allocator;
    {
        var s = try Store.open(a, &wal, 1);
        defer s.deinit();
        wal.fail_sync = true;
        try std.testing.expectError(error.SyncFailure, Q.Proposer.init(id, 0, 42, &s));
        try std.testing.expectError(error.RecoveryRequired, s.load(id));
        try std.testing.expectError(error.RecoveryRequired, s.bind(id, 23));
    }
    wal.fail_sync = false;
    var rng = std.Random.DefaultPrng.init(3);
    {
        var s = try Store.open(a, &wal, 1);
        defer s.deinit();
        var p = try Q.Proposer.init(id, 0, 23, &s);
        const req = try p.request(0, rng.random());
        try std.testing.expectEqual(@as(u64, 42), req.proposal.value);
        wal.fail_sync = true;
        try std.testing.expectError(error.SyncFailure, Q.Recorder.record(id, req, &s));
        try std.testing.expectError(error.RecoveryRequired, Q.Recorder.record(id, req, &s));
    }
    wal.fail_sync = false;
    var s = try Store.open(a, &wal, 1);
    defer s.deinit();
    try std.testing.expectEqual(@as(u64, 42), (try s.load(id)).first.value);
    wal.hole = 1;
    try std.testing.expectError(error.MissingConsensusRecord, Store.open(a, &wal, 1));
    wal.hole = null;
    wal.rows.items[0][0] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Store.open(a, &wal, 1));
}

test "every supported Antfly replication factor requires a strict majority" {
    inline for (.{ 1, 2, 3, 4, 5 }) |n| {
        const Core = qp.Slot(u64, n);
        var wal = TestWal{};
        defer wal.deinit();
        var s = try qp.WalStore(u64, n, TestWal).open(std.testing.allocator, &wal, 10);
        defer s.deinit();
        var p = try Core.Proposer.init(id, 0, 0, &s);
        var rng = std.Random.DefaultPrng.init(31);
        for (0..n / 2 + 1) |peer| {
            const req = try p.request(peer, rng.random());
            const reply = try Core.Recorder.record(id, req, &s);
            const action = try p.receive(peer, reply);
            if (peer == n / 2) {
                try std.testing.expectEqual(@as(u64, 0), action.decide);
            } else {
                try std.testing.expect(action == .wait);
                try std.testing.expect((try p.receive(peer, reply)) == .wait);
            }
        }
    }
}

test "pre-crash acknowledgments cannot advance a different proposal at the same step" {
    var wal = TestWal{};
    defer wal.deinit();
    var s = try Store.open(std.testing.allocator, &wal, 1);
    defer s.deinit();
    var rng = std.Random.DefaultPrng.init(13);
    var original = try Q.Proposer.init(id, 1, 100, &s);
    var restarted = try Q.Proposer.init(id, 1, 101, &s);
    for (0..5) |peer| {
        const stale = try Q.Recorder.record(id, try original.request(peer, rng.random()), &s);
        _ = try restarted.request(peer, rng.random());
        try std.testing.expect((try restarted.receive(peer, stale)) == .wait);
    }
    try std.testing.expectEqual(@as(usize, 0), restarted.replies);
    try std.testing.expectEqual(@as(u64, 4), restarted.step);
}
