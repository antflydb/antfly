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

const TestWal = qp.testing.MemoryWal;
const Store = qp.WalStore(u64, 5, TestWal);

test "quorum counts distinct members of the current slot and step" {
    var wal = TestWal{ .allocator = std.testing.allocator };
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
    var wal = TestWal{ .allocator = std.testing.allocator };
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
    var wal = TestWal{ .allocator = std.testing.allocator };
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

test "synced append with a lost acknowledgement requires recorder recovery" {
    const SyncedWal = struct {
        inner: TestWal,
        lose_reply: bool = false,
        barriers: usize = 0,

        pub fn appendSynced(self: *@This(), bytes: []const u8) !u64 {
            const lsn = try self.inner.append(bytes);
            if (self.lose_reply) return error.LostAcknowledgement;
            return lsn;
        }
        pub fn lastLsn(self: *@This()) u64 {
            return self.inner.lastLsn();
        }
        pub fn readAt(self: *@This(), a: std.mem.Allocator, lsn: u64) @TypeOf(self.inner.readAt(a, lsn)) {
            return self.inner.readAt(a, lsn);
        }
        pub fn sync(self: *@This(), _: bool) !void {
            self.barriers += 1;
        }
    };
    const a = std.testing.allocator;
    const Replica = qp.WalStore(u64, 5, SyncedWal);
    var wal = SyncedWal{ .inner = .{ .allocator = a } };
    defer wal.inner.deinit();
    {
        var store = try Replica.open(a, &wal, 10);
        defer store.deinit();
        var p = try Q.Proposer.init(id, 0, 42, &store);
        var rng = std.Random.DefaultPrng.init(5);
        const vote = try p.request(1, rng.random());
        wal.lose_reply = true;
        try std.testing.expectError(error.LostAcknowledgement, Q.Recorder.record(id, vote, &store));
        try std.testing.expectError(error.RecoveryRequired, Q.Recorder.record(id, vote, &store));
        try std.testing.expectEqual(@as(usize, 1), wal.barriers);
    }
    var store = try Replica.open(a, &wal, 10);
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 42), (try store.load(id)).first.value);
    try std.testing.expectEqual(@as(u64, 42), try store.bind(id, 99));
}

test "every supported Antfly replication factor requires a strict majority" {
    inline for (.{ 1, 2, 3, 4, 5 }) |n| {
        const Core = qp.Slot(u64, n);
        var wal = TestWal{ .allocator = std.testing.allocator };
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
    var wal = TestWal{ .allocator = std.testing.allocator };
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

test "ordered prefix, retry outcomes and content survive recovery with out-of-order learning" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const cfg: Log.Config = .{ .node = 99, .group = 12, .epoch = 3, .members = .{ 99, 71, 88 } };
    var wal = TestWal{ .allocator = std.testing.allocator };
    defer wal.deinit();
    const value = Log.digest(6, "mutation");
    const conflict = Log.digest(6, "other");
    try std.testing.expectError(error.MissingReplicaLog, Log.recover(a, &wal, cfg));
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        try std.testing.expectError(error.ExistingReplicaLog, Log.create(a, &wal, cfg));
        try std.testing.expectError(error.MissingPayload, log.propose(1, value));
        try std.testing.expectError(error.MissingPayload, log.learnFrom(71, try log.slot(1), value));
        try std.testing.expectError(error.PayloadDigestMismatch, log.retain(value, 6, "different"));
        try log.retain(conflict, 6, "other");
        try log.learnFrom(71, try log.slot(3), conflict);
        try std.testing.expectEqual(@as(?u64, null), try log.receipt(6, value));
        try std.testing.expectEqual(@as(?Log.Entry, null), try log.next(a, 0));
    }
    var wrong = cfg;
    std.mem.swap(u64, &wrong.members[1], &wrong.members[2]);
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &wal, wrong));
    {
        var log = try Log.recover(a, &wal, cfg);
        defer log.deinit();
        try log.retain(value, 6, "mutation");
        try log.learnFrom(71, try log.slot(2), value);
        try std.testing.expectEqual(@as(u64, 0), log.committed);
        try log.learnFrom(71, try log.slot(1), value);
        try std.testing.expectEqual(@as(u64, 3), log.committed);
        try std.testing.expectError(error.ConflictingDecision, log.learnFrom(71, try log.slot(3), value));
        const last = wal.lastLsn();
        try log.retain(value, 6, "mutation");
        try log.learnFrom(71, try log.slot(2), value);
        try std.testing.expectEqual(last, wal.lastLsn());
    }
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    try std.testing.expectEqual(@as(?u64, 1), try log.receipt(6, value));
    try std.testing.expectError(error.RequestConflict, log.receipt(6, conflict));
    for (0..3) |cursor| {
        const e = (try log.next(a, cursor)).?;
        defer e.content.deinit(a);
        try std.testing.expectEqual(cursor + 1, e.slot.index);
        try std.testing.expectEqual(@as(u64, 1), e.first_index);
        if (cursor == 0) try std.testing.expect(e.disposition == .execute);
        if (cursor == 1) try std.testing.expect(e.disposition == .duplicate);
        if (cursor == 2) try std.testing.expect(e.disposition == .request_conflict);
        try std.testing.expectEqualStrings(if (cursor == 2) "other" else "mutation", e.content.bytes());
    }
    try std.testing.expectError(error.AppliedIndexAheadOfLog, log.next(a, 4));
}

test "ordered log poisons ambiguous decisions and verifies payloads on read and replay" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const cfg: Log.Config = .{ .node = 5, .group = 7, .epoch = 1, .members = .{5} };
    var wal = TestWal{ .allocator = std.testing.allocator };
    defer wal.deinit();
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        const value = Log.digest(128, "example");
        try log.retain(value, 128, "example");
        var rng = std.Random.DefaultPrng.init(9);
        var p = try log.propose(1, value);
        const r = try log.record(try p.request(0, rng.random()));
        wal.fail_sync = true;
        try std.testing.expectError(error.SyncFailure, log.receive(&p, 5, r));
        try std.testing.expectError(error.RecoveryRequired, log.receipt(128, Log.digest(128, "example")));
        try std.testing.expectError(error.RecoveryRequired, log.fetch(a, value));
        try std.testing.expectError(error.RecoveryRequired, log.readUpperBound());
    }
    wal.fail_sync = false;
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    try std.testing.expectEqual(@as(?u64, 1), try log.receipt(128, Log.digest(128, "example")));
    // An interrupted read has no uncertain write to recover. A subsequent
    // reader can still use the same replica and verify its durable payload.
    wal.cancel_read = true;
    try std.testing.expectError(error.Canceled, log.next(a, 0));
    wal.cancel_read = false;
    const entry = (try log.next(a, 0)).?;
    defer entry.content.deinit(a);
    try std.testing.expectEqualStrings("example", entry.content.bytes());
    const frame = wal.rows.items[1];
    frame[frame.len - 1] ^= 1;
    try std.testing.expectError(error.PayloadDigestMismatch, log.next(a, 0));
    try std.testing.expectError(error.RecoveryRequired, log.receipt(128, Log.digest(128, "example")));
    try std.testing.expectError(error.PayloadDigestMismatch, Log.recover(a, &wal, cfg));
}

test "catch-up retains source identity and a lost apply ack does not repeat a mutation" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const cfg: Log.Config = .{ .node = 5, .group = 7, .epoch = 1, .members = .{ 5, 8, 9 } };
    var wal = TestWal{ .allocator = std.testing.allocator };
    defer wal.deinit();
    var log = try Log.create(a, &wal, cfg);
    defer log.deinit();

    const command = "increment";
    const value = Log.digest(9, command);
    const first = try log.slot(1);
    var wrong = first;
    wrong.group += 1;
    try std.testing.expectError(error.WrongSlot, log.catchUp(8, wrong, value, 9, command));
    try std.testing.expectError(error.UnknownVoter, log.catchUp(1, first, value, 9, command));
    try std.testing.expectError(error.PayloadDigestMismatch, log.catchUp(8, first, value, 9, "changed"));
    try std.testing.expectEqual(@as(u64, 1), wal.lastLsn());
    const retained = (try log.catchUpRetained(8, first, value, 9, command)).?;
    defer retained.deinit();
    try std.testing.expect(try log.catchUpRetained(8, first, value, 9, command) == null);
    try std.testing.expect(try log.catchUpRetained(8, try log.slot(2), value, 9, command) == null);
    const Sink = struct {
        cursor: u64 = 0,
        mutations: usize = 0,

        pub fn appliedIndex(self: *@This(), group: u64) !u64 {
            if (group != 7) return error.WrongGroup;
            return self.cursor;
        }

        pub fn applyEntry(self: *@This(), entry: Log.Entry) !void {
            if (entry.slot.index != self.cursor + 1) return error.OutOfOrderApplication;
            if (entry.disposition == .execute) self.mutations += 1;
            self.cursor = entry.slot.index;
            if (self.cursor == 1) return error.LostApplyAcknowledgment;
        }
    };
    var sink = Sink{};
    const before = wal.reads;
    retained.bytes[retained.bytes.len - 1] ^= 1;
    try std.testing.expectError(error.PayloadDigestMismatch, log.applyOneRetained(a, &sink, &retained));
    try std.testing.expectEqual(0, sink.cursor);
    retained.bytes[retained.bytes.len - 1] ^= 1;
    try std.testing.expectError(error.LostApplyAcknowledgment, log.applyOneRetained(a, &sink, &retained));
    try std.testing.expectEqual(before, wal.reads);
    // A different turn may already have applied this frame. The next
    // slot must still load its own durable payload, even for a duplicate.
    try std.testing.expect(try log.applyOneRetained(a, &sink, &retained));
    try std.testing.expectEqual(before + 1, wal.reads);
    // With the right index but a different configuration, skip the
    // borrowed frame entirely, even if its bytes have become invalid.
    var stale = retained;
    stale.slot.configuration += 1;
    stale.bytes[stale.bytes.len - 1] ^= 1;
    var other = Sink{};
    try std.testing.expectError(error.LostApplyAcknowledgment, log.applyOneRetained(a, &other, &stale));
    try std.testing.expectEqual(before + 2, wal.reads);
    try std.testing.expectEqual(1, other.mutations);
    try std.testing.expect(!try log.applyOne(a, &sink));
    try std.testing.expectEqual(@as(usize, 1), sink.mutations);
    try std.testing.expectEqual(@as(u64, 2), sink.cursor);
}

test "read upper bound recovers votes across holes independently of local decision and binding" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const cfg: Log.Config = .{ .node = 5, .group = 7, .epoch = 1, .members = .{ 5, 8, 9 } };
    var wal = TestWal{ .allocator = a };
    defer wal.deinit();
    const value = Log.digest(8, "value");
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        try log.retain(value, 8, "value");
        _ = try log.propose(18, value);
        var proposal = try log.propose(7, value);
        try std.testing.expectEqual(@as(u64, 0), try log.readUpperBound());
        var rng = std.Random.DefaultPrng.init(4);
        _ = try log.record(try proposal.request(0, rng.random()));
        try std.testing.expectEqual(@as(u64, 7), try log.readUpperBound());
    }
    var recovered = try Log.recover(a, &wal, cfg);
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u64, 0), recovered.committed);
    try std.testing.expectEqual(@as(u64, 7), try recovered.readUpperBound());
    try std.testing.expectEqual(@as(?u256, value), try recovered.recordedValue(try recovered.slot(7)));
    try std.testing.expectEqual(null, try recovered.recordedValue(try recovered.slot(18)));
}

test "fixed application manifest rejects legacy recovery and isolates peer protocols" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const cfg: Log.Config = .{ .node = 99, .group = 12, .epoch = 3, .members = .{ 99, 71, 88 }, .application = 17 };
    var raw = cfg;
    raw.application = 0;
    var other = cfg;
    other.application += 1;
    var peer = cfg;
    peer.node = cfg.members[2];
    var reordered = cfg;
    std.mem.swap(u64, &reordered.members[0], &reordered.members[1]);
    const secret: [32]u8 = @splat(91);
    const key = cfg.peerKey(secret);
    try std.testing.expectEqual(key, peer.peerKey(secret));
    try std.testing.expectEqual(secret, raw.peerKey(secret));
    for ([_]Log.Config{ raw, other, reordered }) |alternative| {
        try std.testing.expect(!std.mem.eql(u8, &key, &alternative.peerKey(secret)));
    }

    var wal = TestWal{ .allocator = a };
    defer wal.deinit();
    var log = try Log.create(a, &wal, cfg);
    log.deinit();
    for ([_]Log.Config{ raw, other, peer, reordered }) |alternative| {
        try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &wal, alternative));
    }
    log = try Log.recover(a, &wal, cfg);
    log.deinit();
    var legacy = TestWal{ .allocator = a };
    defer legacy.deinit();
    log = try Log.create(a, &legacy, raw);
    log.deinit();
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &legacy, cfg));
}

test "pre-incarnation manifests voting keys and handoff frames remain byte compatible" {
    // SHA-256 digests and voting keys from the encoder at 60e33f0644.
    const Log = qp.ReplicaLog(3, TestWal);
    const Profile = enum { raw, fixed, ordered, migrated };
    const Vector = struct { profile: Profile, manifest_hash: []const u8, peer_key: []const u8 };
    const vectors = [_]Vector{
        .{ .profile = .raw, .manifest_hash = "49179c7e2c714c50b97699817cffe10d0cbc3c7664c85612d9a90013c75a5a82", .peer_key = "5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b5b" },
        .{ .profile = .fixed, .manifest_hash = "796ac57db6d8a3cae3a5bb4c1ed31c7134f572d1ef1d215643cc3ba41ea3b2dc", .peer_key = "38e33de8390e69231e8b8dd2b4c9c2e9862b183f909ade4a8e48f1d2cf6f6327" },
        .{ .profile = .ordered, .manifest_hash = "56b44f655a1b34c5ae5c7e2e36286c20e7921a135d8cd39033216abd5688d5db", .peer_key = "4ca8f1c98a03444728b4b3a92ad41d5b285deac527c8af41692e5e5d88f5e1ea" },
        .{ .profile = .migrated, .manifest_hash = "7540c936b71cc1af9993a800e068b95ffd947ef2590a92055192ae5b30266a47", .peer_key = "6c014b759501c98a96d596693edfb8bb54f59f082c6ebb54163c206f100c6988" },
    };
    for (vectors) |v| {
        const cfg: Log.Config = .{
            .node = 1,
            .group = 14,
            .epoch = 1,
            .members = .{ 1, 2, 3 },
            .application = if (v.profile == .raw) 0 else 17,
            .ordered_membership = v.profile == .ordered,
            .snapshot_base = if (v.profile == .migrated) .{ .index = 13, .hash = @splat(7) } else null,
        };
        var wal = TestWal{ .allocator = std.testing.allocator };
        defer wal.deinit();
        var log = try Log.create(std.testing.allocator, &wal, cfg);
        defer log.deinit();
        var hash: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(wal.rows.items[0], &hash, .{});
        try std.testing.expectEqualStrings(v.manifest_hash, &std.fmt.bytesToHex(hash, .lower));
        const key = cfg.peerKey(@splat(91));
        try std.testing.expectEqualStrings(v.peer_key, &std.fmt.bytesToHex(key, .lower));
        if (v.profile == .ordered) {
            const bytes = try Log.PeerProtocol.encode(std.testing.allocator, &key, 1024, .{
                .from = 1,
                .to = 3,
                .slot = try log.slot(1),
                .message = .{ .history_bound = .{ .index = 13, .hash = @splat(7), .application = 17 } },
            });
            defer std.testing.allocator.free(bytes);
            std.crypto.hash.sha2.Sha256.hash(bytes, &hash, .{});
            try std.testing.expectEqualStrings("111cde1bf486dff48dce3926eed684b805daedeb31a0e2090cf3511ed0357c18", &std.fmt.bytesToHex(hash, .lower));
        }
    }
}

test "membership handoff resumes every WAL boundary and preserves two generations of history" {
    const a = std.testing.allocator;
    const Old = qp.ReplicaLog(3, TestWal);
    const Five = qp.ReplicaLog(5, TestWal);
    const cfg: Old.Config = .{ .node = 1, .members = .{ 1, 2, 3 }, .group = 14, .epoch = 1, .ordered_membership = true };
    const members = [5]u64{ 3, 4, 5, 6, 7 };
    try std.testing.expectError(error.InvalidConfiguration, qp.membership.encode(a, 2, &.{ 3, 3 }));
    try std.testing.expectError(error.InvalidConfiguration, qp.membership.encode(a, 2, &.{0}));
    var source = TestWal{ .allocator = a };
    defer source.deinit();
    var old = try Old.create(a, &source, cfg);
    defer old.deinit();
    var fixed = cfg;
    fixed.ordered_membership = false;
    try std.testing.expectError(error.ReplicaManifestMismatch, Old.recover(a, &source, fixed));
    const secret: [32]u8 = @splat(21);
    try std.testing.expect(!std.meta.eql(fixed.peerKey(secret), cfg.peerKey(secret)));
    try std.testing.expect(!std.meta.eql(cfg.handoffKey(secret, 3), cfg.peerKey(secret)));
    try std.testing.expect(!std.meta.eql(cfg.handoffKey(secret, 3), cfg.handoffKey(secret, 7)));
    var full = TestWal{ .allocator = a };
    defer full.deinit();
    try std.testing.expectError(error.ParentNotSealed, Five.installSuccessor(a, &full, &old, 7, members));
    try std.testing.expectEqual(@as(u64, 0), full.lastLsn());
    const bytes = try qp.membership.encode(a, 2, &members);
    defer a.free(bytes);
    // A client may submit the exact same bytes with ID zero. It receives
    // an ordinary command receipt distinct from the terminal decision.
    const value = Old.digest(0, bytes);
    try old.retain(value, 0, bytes);
    try std.testing.expectError(error.MissingCommittedPrefix, old.propose(2, value));
    const future: Old.Request = .{ .slot = try old.slot(2), .step = 4, .proposal = .{ .value = value, .priority = 7, .author = 2 } };
    try std.testing.expectError(error.MissingCommittedPrefix, old.record(future));
    try old.learnFrom(2, try old.slot(1), value);
    try old.learnFrom(2, try old.slot(2), value);
    const stop = Old.sealDigest(bytes);
    try std.testing.expect(value != stop);
    try old.retain(stop, 0, bytes);
    // An unacknowledged decision sync poisons the source. Recovery must
    // discover the terminal slot before any old request can get a vote.
    source.fail_sync = true;
    try std.testing.expectError(error.SyncFailure, old.learnFrom(2, try old.slot(3), stop));
    try std.testing.expectError(error.RecoveryRequired, Five.installSuccessor(a, &full, &old, 7, members));
    source.fail_sync = false;
    var restarted = try Old.recover(a, &source, cfg);
    defer restarted.deinit();
    try std.testing.expectError(error.ConfigurationSealed, restarted.propose(4, value));
    var wrong = members;
    std.mem.swap(u64, &wrong[2], &wrong[3]);
    try std.testing.expectError(error.WrongSuccessor, Five.installSuccessor(a, &full, &restarted, 7, wrong));
    var middle = try Five.installSuccessor(a, &full, &restarted, 7, members);
    defer middle.deinit();
    const activation_lsn = full.lastLsn();
    for (0..activation_lsn + 1) |limit| {
        var torn = TestWal{ .allocator = a };
        defer torn.deinit();
        for (full.rows.items[0..limit]) |frame| _ = try torn.append(frame);
        if (limit > 0 and limit < activation_lsn)
            try std.testing.expectError(error.IncompleteHandoff, Five.recover(a, &torn, middle.config));
        if (limit == 0) try std.testing.expectError(error.ParentHistoryRequired, Five.create(a, &torn, middle.config));
        var resumed = try Five.installSuccessor(a, &torn, &restarted, 7, members);
        defer resumed.deinit();
        try std.testing.expectEqual(activation_lsn, torn.lastLsn());
        try std.testing.expectEqualDeep(full.rows.items, torn.rows.items);
        try std.testing.expectEqual(@as(?u64, 1), try resumed.receipt(0, value));
        try std.testing.expectEqual(restarted.prefix_hash, resumed.prefix_hash);
    }
    var expected = middle.config;
    expected.parent = null;
    var offline = try Five.recoverInstalled(a, &full, expected);
    try std.testing.expectError(error.WrongSuccessor, offline.requirePredecessorPlan(a, @splat(14)));
    offline.deinit();
    expected.members = wrong;
    try std.testing.expectError(error.ReplicaManifestMismatch, Five.recoverInstalled(a, &full, expected));
    // Even a different, internally consistent manifest must match the voters
    // actually named by the inherited terminal decision at activation.
    std.mem.swap([8]u8, full.rows.items[0][28 + 16 ..][0..8], full.rows.items[0][28 + 24 ..][0..8]);
    try std.testing.expectError(error.WrongSuccessor, Five.recoverInstalled(a, &full, expected));
    std.mem.swap([8]u8, full.rows.items[0][28 + 16 ..][0..8], full.rows.items[0][28 + 24 ..][0..8]);
    expected = middle.config;
    expected.parent = null;
    const manifest = full.rows.items[0];
    manifest[manifest.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Five.recoverInstalled(a, &full, expected));
    manifest[manifest.len - 1] ^= 1;
    try std.testing.expectError(error.HistoricalSlot, middle.propose(1, value));
    try std.testing.expectError(error.WrongSuccessor, middle.propose(4, stop));
    const final_members = [3]u64{ 10, 11, 12 };
    const stop3 = try qp.membership.encode(a, 3, &final_members);
    defer a.free(stop3);
    // A real majority of the successor elects both entries through the
    // slot protocol. The other two members of the five-voter set stay down.
    var w3 = TestWal{ .allocator = a };
    defer w3.deinit();
    var w4 = TestWal{ .allocator = a };
    defer w4.deinit();
    var voter3 = try Five.installSuccessor(a, &w3, &restarted, 3, members);
    defer voter3.deinit();
    var voter4 = try Five.installSuccessor(a, &w4, &restarted, 4, members);
    defer voter4.deinit();
    var rng = std.Random.DefaultPrng.init(539);
    const majority = [_]*Five{ &voter3, &voter4, &middle };
    for ([_][]const u8{ bytes, stop3 }, [_]u128{ 0, 0 }, 4..) |data, request, index| {
        const digest = if (index == 5) Five.sealDigest(data) else Five.digest(request, data);
        for (majority) |voter| try voter.retain(digest, request, data);
        var proposer = try voter3.propose(index, digest);
        for (majority, 0..) |voter, i| {
            const response = try voter.record(try proposer.request(voter.local, rng.random()));
            const action = try voter3.receive(&proposer, voter.config.node, response);
            if (i < 2) try std.testing.expect(action == .wait) else try std.testing.expectEqual(digest, action.decide);
        }
        for (majority[1..]) |voter| try voter.catchUp(3, try voter.slot(index), digest, request, data);
    }
    var last = TestWal{ .allocator = a };
    defer last.deinit();
    var leaf = try Old.installSuccessor(a, &last, &middle, 10, final_members);
    defer leaf.deinit();
    var restored = try Old.recover(a, &last, leaf.config);
    defer restored.deinit();
    try std.testing.expectEqualSlices(u64, &.{ 3, 5 }, restored.inherited_cuts.items);
    try std.testing.expectEqual(middle.prefix_hash, restored.prefix_hash);
    try std.testing.expectEqual(@as(?u64, 1), try restored.receipt(0, value));
    try std.testing.expectError(error.RequestConflict, restored.receipt(0, Old.digest(0, "other")));
    try restored.catchUp(11, try restored.slot(6), Old.digest(18, "new"), 18, "new");
    for ([_]u64{ 1, 1, 1, 2, 2, 3 }, 0..) |epoch, i| {
        const entry = (try restored.next(a, i)) orelse return error.MissingEntry;
        defer entry.content.deinit(a);
        try std.testing.expectEqual(epoch, entry.slot.configuration);
        const position = try restored.committedPosition(entry.slot.index);
        try std.testing.expectEqual(epoch, position.epoch);
        try std.testing.expectEqual(entry.value, position.value);
        const disposition: @TypeOf(entry.disposition) = switch (i) {
            0, 5 => .execute,
            1, 3 => .duplicate,
            2, 4 => .reconfigure,
            else => unreachable,
        };
        try std.testing.expectEqual(disposition, entry.disposition);
    }
}

test "a restarted preferred proposer preserves its fast decision across different majorities" {
    const Core = qp.Slot(u64, 3);
    const Replica = qp.WalStore(u64, 3, TestWal);
    const a = std.testing.allocator;
    var wals: [3]TestWal = @splat(.{ .allocator = a });
    defer for (&wals) |*wal| wal.deinit();
    var rng = std.Random.DefaultPrng.init(4);

    // The proposer halts after the first fast quorum and never announces its
    // choice. All three recorders and the preferred proposer reopen from WAL.
    for ([_][2]usize{ .{ 0, 1 }, .{ 2, 1 } }, [_]u64{ 42, 43 }) |quorum, input| {
        var replicas: [3]Replica = undefined;
        var opened: usize = 0;
        defer for (replicas[0..opened]) |*replica| replica.deinit();
        for (&replicas, &wals, 1..) |*replica, *wal, node| {
            replica.* = try Replica.open(a, wal, node);
            opened += 1;
        }
        var proposer = try Core.Proposer.init(id, 0, input, &replicas[0]);
        for (quorum, 0..) |voter, i| {
            const request = try proposer.request(voter, rng.random());
            const reply = try Core.Recorder.record(id, request, &replicas[voter]);
            const action = try proposer.receive(voter, reply);
            const expected: Core.Action = if (i == 0) .wait else .{ .decide = 42 };
            try std.testing.expectEqualDeep(expected, action);
        }
    }
}

test "a cold backup preserves an unannounced slow decision across a later round" {
    const Core = qp.Slot(u64, 3);
    const Replica = qp.WalStore(u64, 3, TestWal);
    // Copy the recovered recorders at each branch. The protocol still generates
    // requests, records transitions, and counts replies through its normal API.
    const BranchRecorder = struct {
        state: Core.Recorder,

        pub fn load(self: *@This(), _: qp.SlotId) !Core.Recorder {
            return self.state;
        }
        pub fn save(self: *@This(), _: qp.SlotId, before: Core.Recorder, req: Core.Request) !void {
            try std.testing.expectEqualDeep(self.state, before);
            self.state = try before.after(req);
        }
    };
    const Schedule = struct {
        // Disjoint backups draw different, non-fast priorities at step four.
        // The lower-priority value is first at the intersection recorder.
        byte: u8,

        fn fill(self: *@This(), buffer: []u8) void {
            @memset(buffer, self.byte);
        }

        fn send(p: *Core.Proposer, voter: usize, replicas: anytype, random: std.Random) !Core.Action {
            const req = try p.request(voter, random);
            return p.receive(voter, try Core.Recorder.record(id, req, &replicas[voter]));
        }

        fn quorum(p: *Core.Proposer, first: usize, second: usize, replicas: anytype, random: std.Random) !Core.Action {
            try std.testing.expectEqual(.wait, try send(p, first, replicas, random));
            return send(p, second, replicas, random);
        }

        // Interrupt the recovery proposer after one recorder has saved a
        // request. A second request from that proposer is still in flight
        // when a fresh proposer starts with a different client value.
        fn interrupt(active: Core.Proposer, fresh: Core.Proposer, initial: [3]BranchRecorder, chosen: u64) !void {
            for (0..3) |first| {
                for (0..3) |last| {
                    if (first == last) continue;
                    const absent = 3 - first - last;
                    var draws = std.Random.DefaultPrng.init(active.step * 9 + first * 3 + last);
                    const random = draws.random();
                    var stores = initial;
                    var interrupted = active;
                    const saved = try interrupted.request(absent, random);
                    _ = try Core.Recorder.record(id, saved, &stores[absent]);
                    const delayed = try interrupted.request(last, random);
                    var restarted = fresh;
                    try std.testing.expectEqual(.wait, try send(&restarted, first, &stores, random));
                    _ = try Core.Recorder.record(id, delayed, &stores[last]);
                    var action = try send(&restarted, last, &stores, random);
                    for (0..16) |_| {
                        switch (action) {
                            .decide => |value| {
                                try std.testing.expectEqual(chosen, value);
                                break;
                            },
                            .broadcast => action = try quorum(&restarted, first, last, &stores, random),
                            .wait => return error.MajorityDidNotRespond,
                        }
                    } else return error.MajorityDidNotDecide;
                }
            }
        }

        fn explore(p: Core.Proposer, recorders: [3]BranchRecorder, chosen: u64, seed: u64, decisions: *[11]usize) anyerror!void {
            try std.testing.expect(p.step <= 10);
            for (0..3) |first| {
                for (0..3) |last| {
                    if (first == last) continue;
                    var next = p;
                    var stores = recorders;
                    const branch = seed *% 7 +% (first * 3 + last);
                    var draws = std.Random.DefaultPrng.init(branch);
                    switch (try quorum(&next, first, last, &stores, draws.random())) {
                        .wait => return error.MajorityDidNotRespond,
                        .broadcast => try explore(next, stores, chosen, branch, decisions),
                        .decide => |value| {
                            try std.testing.expectEqual(chosen, value);
                            decisions[p.step] += 1;
                        },
                    }
                }
            }
        }
    };
    const a = std.testing.allocator;
    var high_draw = Schedule{ .byte = 0xcc };
    var low_draw = Schedule{ .byte = 0x11 };
    const higher = std.Random.init(&high_draw, Schedule.fill);
    const lower = std.Random.init(&low_draw, Schedule.fill);

    for (0..3) |shared| {
        for ([_]bool{ false, true }) |low_reply_last| {
            const left = (shared + 1) % 3;
            const right = (shared + 2) % 3;
            var wals: [3]TestWal = @splat(.{ .allocator = a });
            defer for (&wals) |*wal| wal.deinit();
            var chosen: u64 = undefined;
            for (0..2) |pass| {
                var replicas: [3]Replica = undefined;
                var opened: usize = 0;
                defer for (replicas[0..opened]) |*replica| replica.deinit();
                for (&replicas, &wals, 1..) |*replica, *wal, node| {
                    replica.* = try Replica.open(a, wal, node);
                    opened += 1;
                }
                if (pass == 0) {
                    var winner = try Core.Proposer.init(id, 1, 42, &replicas[1]);
                    var other = try Core.Proposer.init(id, 2, 43, &replicas[2]);
                    try std.testing.expectEqual(.broadcast, try Schedule.quorum(&other, shared, right, &replicas, lower));
                    try std.testing.expectEqual(.broadcast, try Schedule.quorum(&winner, left, shared, &replicas, higher));
                    try std.testing.expectEqual(42, winner.proposal.value);
                    try std.testing.expectEqual(43, other.proposal.value);
                    try std.testing.expectEqual(.broadcast, try Schedule.quorum(&winner, left, shared, &replicas, higher));
                    try std.testing.expectEqual(.broadcast, try Schedule.quorum(&other, shared, right, &replicas, lower));
                    try std.testing.expectEqual(6, winner.step);
                    chosen = (try Schedule.quorum(&winner, left, shared, &replicas, higher)).decide;
                    try std.testing.expectEqual(42, chosen);
                    try std.testing.expectEqual(.wait, try Schedule.send(&other, right, &replicas, lower));
                    // Both proposers halt. Only recorder WALs survive.
                    continue;
                }

                var recovery = try Core.Proposer.init(id, 2, 44, &replicas[2]);
                if (!low_reply_last) {
                    var initial: [3]BranchRecorder = undefined;
                    for (&initial, &replicas) |*copy, *replica| copy.state = try replica.load(id);
                    var decisions: [11]usize = @splat(0);
                    try Schedule.explore(recovery, initial, chosen, shared, &decisions);
                    try std.testing.expect(decisions[6] > 0 and decisions[10] > 0);
                }
                const first = if (low_reply_last) shared else right;
                const last = if (low_reply_last) right else shared;
                try std.testing.expectEqual(.broadcast, try Schedule.quorum(&recovery, first, last, &replicas, lower));
                try std.testing.expectEqual(6, recovery.step);
                if (low_reply_last) {
                    try std.testing.expectEqual(43, recovery.proposal.value);
                    // Quorum intersection prevents that value from deciding
                    // at six. Step seven carries the winner into round two.
                    for (6..11) |step| {
                        try std.testing.expectEqual(step, recovery.step);
                        var cut: [3]BranchRecorder = undefined;
                        for (&cut, &replicas) |*copy, *replica| copy.state = try replica.load(id);
                        const fresh = try Core.Proposer.init(id, 2, 45, &replicas[2]);
                        try Schedule.interrupt(recovery, fresh, cut, chosen);
                        if (step == 10) break;
                        try std.testing.expectEqual(.broadcast, try Schedule.quorum(&recovery, first, last, &replicas, lower));
                    }
                    try std.testing.expectEqual(10, recovery.step);
                }
                try std.testing.expectEqual(chosen, (try Schedule.quorum(&recovery, first, last, &replicas, lower)).decide);
            }
        }
    }
}

test "two cold backups recover a slow decision at step fourteen" {
    try replaySlowRecovery(.lost_reply);
}

test "two cold backups recover a slow decision at step eighteen" {
    try replaySlowRecovery(.paired);
}

test "a delayed step nine reply races a step twelve retry after recorder restart" {
    try replaySlowRecovery(.delayed_reply);
}

test "a cold backup recovers through tied and changing priority draws" {
    try replaySlowRecovery(.draws);
}

test "a cold backup retries a lost randomized vote after the recorder restarts" {
    try replaySlowRecovery(.retry_draw);
}

test "two cold backups independently retry outstanding draws across recorder restarts" {
    try replaySlowRecovery(.concurrent_draws);
}

test "two cold backups retry step twelve draws before deciding at step eighteen" {
    try replaySlowRecovery(.later_retries);
}

test "two backups retry draws across two rounds before deciding at step twenty two" {
    try replaySlowRecovery(.repeated_retries);
}

test "two cold backups retain the original decision through 64 consecutive lost draw rounds" {
    try replaySlowRecovery(.long_retries);
}

test "two cold backups recover with lost replies in all four phases including the deciding quorum" {
    try replaySlowRecovery(.all_phases);
}

test "two cold backups hold overlapping step nine and step twelve replies across WAL reopen" {
    try replaySlowRecovery(.overlapping_replies);
}

test "two cold backups hold overlapping step thirteen and step sixteen replies across WAL reopen" {
    try replaySlowRecovery(.later_overlap);
}

fn replaySlowRecovery(comptime trace: enum { lost_reply, paired, delayed_reply, overlapping_replies, later_overlap, draws, retry_draw, concurrent_draws, later_retries, repeated_retries, long_retries, all_phases }) !void {
    const delayed_reply = trace == .delayed_reply or trace == .overlapping_replies;
    const retry_twelve = trace == .overlapping_replies or trace == .later_retries or trace == .repeated_retries or trace == .long_retries or trace == .all_phases;
    // LaterOverlapSpec pairs every delivery before step thirteen.
    const later_retries = retry_twelve or trace == .later_overlap;
    const Core = qp.Slot(u64, 3);
    const Replica = qp.WalStore(u64, 3, TestWal);
    const Schedule = struct {
        const priorities: [2][3]u32 = .{ .{ 3, 1, 2 }, .{ 1, 3, 2 } };

        const Lost = struct {
            proposer: *Core.Proposer,
            voter: usize,
            request: Core.Request,
            reply: Core.Reply,

            fn record(p: *Core.Proposer, voter: usize, priority: ?u32, stores: *[3]Replica, random: std.Random) !@This() {
                if (priority) |rank| p.priorities[voter] = rank;
                const req = try p.request(voter, random);
                return .{ .proposer = p, .voter = voter, .request = req, .reply = try Core.Recorder.record(id, req, &stores[voter]) };
            }

            fn retry(self: @This(), stores: *[3]Replica, logs: *[3]TestWal, random: std.Random) !void {
                try std.testing.expectEqual(.broadcast, try self.retryAction(stores, logs, random));
            }

            fn retryAction(self: @This(), stores: *[3]Replica, logs: *[3]TestWal, random: std.Random) !Core.Action {
                const i = self.voter;
                const reopened = try Replica.open(std.testing.allocator, &logs[i], i + 1);
                stores[i].deinit();
                stores[i] = reopened;
                const req = try self.proposer.request(i, random);
                try std.testing.expectEqualDeep(self.request, req);
                const reply = try Core.Recorder.record(id, req, &stores[i]);
                try std.testing.expectEqualDeep(self.reply, reply);
                const action = try self.proposer.receive(i, reply);
                try std.testing.expectEqual(.wait, try self.proposer.receive(i, self.reply));
                return action;
            }
        };

        // Recorder one has advanced three steps since its durable reply.
        // Race both delivery orders against a retry after reopening the WAL.
        fn raceHeld(held: Lost, backup: usize, step: u64, stores: *[3]Replica, logs: *[3]TestWal, random: std.Random) !void {
            const p = held.proposer;
            const reopened = try Replica.open(std.testing.allocator, &logs[1], 2);
            stores[1].deinit();
            stores[1] = reopened;
            const req = try p.request(1, random);
            try std.testing.expectEqualDeep(held.request, req);
            const current = try Core.Recorder.record(id, req, &stores[1]);
            try std.testing.expectEqual(step, held.reply.step);
            try std.testing.expectEqual(step + 3, current.step);
            var retry_first = p.*;
            try std.testing.expectEqual(.broadcast, try retry_first.receive(1, current));
            try std.testing.expectEqual(.wait, try retry_first.receive(1, held.reply));
            try std.testing.expectEqual(.broadcast, try p.receive(1, held.reply));
            try std.testing.expectEqual(step + 1, p.step);
            try std.testing.expectEqual(.wait, try p.receive(1, current));
            try std.testing.expectEqual(.broadcast, try pair(p, backup, 0, 1, stores, random));
            try std.testing.expectEqualDeep(retry_first, p.*);
        }

        fn send(p: *Core.Proposer, backup: usize, voter: usize, store: *Replica, random: std.Random) !Core.Action {
            if (p.step % 4 == 0) {
                p.priorities[voter] = if (trace == .draws or trace == .retry_draw or trace == .concurrent_draws)
                    if ((p.step == 8 and voter == 2) or (p.step == 12 and voter == 0)) 2 else 1
                else if (later_retries)
                    if (priorities[backup][voter] == 3) 2 else 1
                else
                    priorities[backup][voter];
            }
            const req = try p.request(voter, random);
            return p.receive(voter, try Core.Recorder.record(id, req, store));
        }

        fn pair(p: *Core.Proposer, backup: usize, first: usize, last: usize, stores: *[3]Replica, random: std.Random) !Core.Action {
            try std.testing.expectEqual(.wait, try send(p, backup, first, &stores[first], random));
            return send(p, backup, last, &stores[last], random);
        }
    };
    const a = std.testing.allocator;
    var wals: [3]TestWal = @splat(.{ .allocator = a });
    defer for (&wals) |*wal| wal.deinit();
    var rng = std.Random.DefaultPrng.init(33);
    const random = rng.random();
    const winner: Core.Proposal = .{ .priority = 3, .author = 1, .value = 42 };
    const loser: Core.Proposal = .{ .priority = 1, .author = 2, .value = 43 };
    var delayed: Core.Request = undefined;

    for (0..2) |restart| {
        var replicas: [3]Replica = undefined;
        var opened: usize = 0;
        defer for (replicas[0..opened]) |*replica| replica.deinit();
        for (&replicas, &wals, 1..) |*replica, *wal, node| {
            replica.* = try Replica.open(a, wal, node);
            opened += 1;
        }

        if (restart == 0) {
            // Establish the durable step-six decision in the model's
            // initial state and keep the winner's last request in flight.
            for (&replicas, 0..) |*replica, voter| {
                const prior = if (voter == 2) loser else winner;
                _ = try Core.Recorder.record(id, .{ .slot = id, .step = 5, .proposal = prior }, replica);
            }
            _ = try Core.Recorder.record(id, .{ .slot = id, .step = 6, .proposal = loser }, &replicas[2]);
            var original: Core.Proposer = .{ .slot = id, .step = 6, .proposal = winner, .preferred = false };
            delayed = try original.request(2, random);
            try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&original, 0, 0, 1, &replicas, random));
            continue;
        }

        // Replay the later-round reachability trace from
        // QuePaxaSlowRecovery with real proposer and WAL transitions.
        if (trace != .paired and !delayed_reply and !later_retries) _ = try Core.Recorder.record(id, delayed, &replicas[2]);
        var first = try Core.Proposer.init(id, 1, 43, &replicas[1]);
        var second = try Core.Proposer.init(id, 2, 43, &replicas[2]);
        try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 0, &replicas[0], random));
        try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
        if (trace == .draws or trace == .retry_draw or trace == .concurrent_draws) {
            var outstanding: Schedule.Lost = undefined;
            // DrawSpec reachability witness. The first backup holds a
            // step-four reply while the second catches up and draws two
            // equal low priorities at step eight.
            try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 2, &replicas[2], random));
            for (6..9) |step| {
                try std.testing.expectEqual(step, second.step);
                if (trace == .concurrent_draws and step == 8) {
                    // The second backup loses its reply from voter 1. That
                    // durable draw lets the first backup catch up to step 8
                    // and lose a different draw before either one retries.
                    const lost = try Schedule.Lost.record(&second, 1, 1, &replicas, random);
                    try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 1, &replicas[1], random));
                    try std.testing.expectEqual(8, first.step);
                    outstanding = try Schedule.Lost.record(&first, 2, 2, &replicas, random);
                    try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
                    try lost.retry(&replicas, &wals, random);
                    continue;
                }
                if (trace == .retry_draw and step == 8) {
                    // Lose the reply after persisting the low draw. Count a
                    // different voter before retrying the original request.
                    const lost = try Schedule.Lost.record(&second, 0, 1, &replicas, random);
                    try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 1, &replicas[1], random));
                    try lost.retry(&replicas, &wals, random);
                    continue;
                }
                try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
            }
            try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
            if (trace != .concurrent_draws) try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 1, &replicas[1], random));
            try std.testing.expectEqual(8, first.step);
            try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 1, &replicas[1], random));
            try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 1, &replicas[1], random));
            try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
            if (trace == .concurrent_draws) {
                // One backup already advanced twice. The other must retain
                // its original draw, including across a recorder restart.
                try outstanding.retry(&replicas, &wals, random);
            } else try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 2, &replicas[2], random));
            try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 1, &replicas[1], random));
            // The higher priority at recorder two prevents the step-ten
            // decision. The second backup redraws on its next round.
            try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 1, &replicas[1], random));
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
            try std.testing.expectEqual(12, second.step);
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 1, 2, &replicas, random));
            try std.testing.expectEqual(14, second.step);
            try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&second, 1, 1, 2, &replicas, random));
            continue;
        }
        try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 2, &replicas[2], random));
        if (trace == .paired or delayed_reply or later_retries) {
            // PairedSpec witness. The first backup stalls midway through
            // step nine. Its second reply catches it up to step twelve.
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 2, &replicas, random));
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
            try std.testing.expectEqual(9, first.step);
            try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 0, &replicas[0], random));
            try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 1, &replicas[1], random));
            try std.testing.expectEqual(8, second.step);
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 1, 2, &replicas, random));
            const held = if (delayed_reply)
                try Schedule.Lost.record(&first, 1, null, &replicas, random)
            else
                undefined;
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 1, 0, &replicas, random));
            for (10..12) |step| {
                try std.testing.expectEqual(step, second.step);
                try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
            }
            try std.testing.expectEqual(12, second.step);
            var pending: Schedule.Lost = undefined;
            if (retry_twelve) {
                // Persist voter zero's draw but withhold its reply. The
                // first proposer can still learn step twelve from voter one.
                pending = try Schedule.Lost.record(&second, 0, 1, &replicas, random);
                try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 1, &replicas[1], random));
            } else try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
            if (delayed_reply) {
                try Schedule.raceHeld(held, 0, 9, &replicas, &wals, random);
            } else try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 1, &replicas[1], random));
            try std.testing.expectEqual(12, first.step);
            var other: Schedule.Lost = undefined;
            if (retry_twelve) {
                other = try Schedule.Lost.record(&first, 2, 1, &replicas, random);
                try pending.retry(&replicas, &wals, random);
            }
            // Interleave step thirteen before the first backup completes
            // its phase-zero draw on a different majority.
            try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 0, &replicas[0], random));
            try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
            if (retry_twelve) {
                try other.retry(&replicas, &wals, random);
            } else try std.testing.expectEqual(.broadcast, try Schedule.send(&first, 0, 2, &replicas[2], random));
            if (trace == .later_overlap) {
                try std.testing.expectEqual(13, second.step);
                const thirteen = try Schedule.Lost.record(&second, 1, null, &replicas, random);
                for (13..16) |step| {
                    try std.testing.expectEqual(step, first.step);
                    try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
                }
                const sixteen = try Schedule.Lost.record(&first, 0, 2, &replicas, random);
                try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 1, &replicas[1], random));
                try Schedule.raceHeld(thirteen, 1, 13, &replicas, &wals, random);
                try sixteen.retry(&replicas, &wals, random);
                try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
                try std.testing.expectEqual(18, first.step);
                try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
                try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
                try std.testing.expectEqual(18, second.step);
                try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
                continue;
            }
            const decision_step = switch (trace) {
                .long_retries => 12 + 4 * 64 + 2,
                .repeated_retries => 22,
                else => 18,
            };
            for (13..decision_step) |step| {
                if (step % 4 == 0 and step + 2 < decision_step) {
                    // The second backup still holds one reply from the prior
                    // round. It catches up at voter two while the first
                    // backup's low draw at voter zero is in flight.
                    try std.testing.expectEqual(step - 3, second.step);
                    try std.testing.expectEqual(step, first.step);
                    const low = try Schedule.Lost.record(&first, 0, 1, &replicas, random);
                    try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 2, &replicas[2], random));
                    try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 2, &replicas[2], random));
                    try std.testing.expectEqual(step, second.step);
                    const high_draw = try Schedule.Lost.record(&second, 1, 2, &replicas, random);
                    try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 2, &replicas[2], random));
                    try high_draw.retry(&replicas, &wals, random);
                    try low.retry(&replicas, &wals, random);
                    // The high draw reaches the next quorum ahead of the
                    // low one, forcing another round.
                    try std.testing.expectEqual(.wait, try Schedule.send(&second, 1, 0, &replicas[0], random));
                    continue;
                }
                try std.testing.expectEqual(step, first.step);
                if (trace == .all_phases and step % 4 != 0) {
                    try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 0, &replicas[0], random));
                    const lost = try Schedule.Lost.record(&first, 1, null, &replicas, random);
                    try lost.retry(&replicas, &wals, random);
                } else try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
            }
            try std.testing.expectEqual(decision_step, first.step);
            if (trace == .all_phases) {
                try std.testing.expectEqual(.wait, try Schedule.send(&first, 0, 0, &replicas[0], random));
                const lost = try Schedule.Lost.record(&first, 1, null, &replicas, random);
                try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try lost.retryAction(&replicas, &wals, random));
                continue;
            }
            try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
            continue;
        }
        for (6..9) |step| {
            try std.testing.expectEqual(step, first.step);
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&first, 0, 0, 1, &replicas, random));
        }
        const step_nine = try first.request(0, random);
        _ = try Core.Recorder.record(id, step_nine, &replicas[0]);
        try std.testing.expectEqual(.broadcast, try Schedule.send(&second, 1, 1, &replicas[1], random));
        try std.testing.expectEqual(8, second.step);
        try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 1, 2, &replicas, random));
        for (9..14) |step| {
            try std.testing.expectEqual(step, second.step);
            try std.testing.expectEqual(.broadcast, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
        }
        try std.testing.expectEqual(14, second.step);
        try std.testing.expectEqualDeep(Core.Action{ .decide = winner.value }, try Schedule.pair(&second, 1, 0, 1, &replicas, random));
    }
}

test "competing proposers agree after reordered traffic and repeated cold restarts" {
    try exerciseReorderedRestarts(3, 96, 1200, 14);
}

test "five competing proposers preserve decisions on every cold majority" {
    try exerciseReorderedRestarts(5, 1024, 4800, 18);
}

test "seven competing proposers preserve decisions through every four voter quorum" {
    try exerciseReorderedRestarts(7, 128, 9600, 14);
}

fn exerciseReorderedRestarts(comptime voters: usize, schedules: usize, ticks: usize, minimum_decision_step: u64) !void {
    const Core = qp.Slot(u64, voters);
    const Replica = qp.WalStore(u64, voters, TestWal);
    const quorum = voters / 2 + 1;
    const Delivery = union(enum) {
        request: struct { from: u8, to: u8, value: Core.Request },
        reply: struct { from: u8, to: u8, value: Core.Reply },
    };
    const Transport = struct {
        fn recover(members: [quorum]usize, history: *const [voters]TestWal, branch: *[voters]TestWal, candidate: u64, random: std.Random, delayed: ?*const [voters]?Core.Request) !u64 {
            for (history, branch) |source, *dest| {
                for (source.rows.items) |frame| _ = try dest.append(frame);
            }
            var replicas: [quorum]Replica = undefined;
            var opened: usize = 0;
            defer for (replicas[0..opened]) |*replica| replica.deinit();
            for (members) |voter| {
                replicas[opened] = try Replica.open(std.testing.allocator, &branch[voter], voter + 1);
                opened += 1;
            }
            var proposer = try Core.Proposer.init(id, @intCast(members[0]), candidate, &replicas[0]);
            for (0..64) |round| {
                var action: Core.Action = .wait;
                for (members, &replicas) |voter, *replica| {
                    try std.testing.expectEqual(.wait, action);
                    const request = try proposer.request(voter, random);
                    // A pre-crash request races the new proposal. Its original
                    // sender is gone, so only the new reply can be counted.
                    if (round == 0) {
                        if (delayed) |traffic| {
                            if (traffic[voter]) |stale| _ = try Core.Recorder.record(id, stale, replica);
                        }
                    }
                    const reply = try Core.Recorder.record(id, request, replica);
                    action = try proposer.receive(voter, reply);
                }
                switch (action) {
                    .decide => |value| return value,
                    .broadcast => {},
                    .wait => return error.MajorityDidNotRespond,
                }
            }
            return error.MajorityDidNotDecide;
        }

        fn broadcast(pending: *std.ArrayListUnmanaged(Delivery), proposer: *Core.Proposer, node: u8, random: std.Random) !void {
            for (0..voters) |index| {
                const to: u8 = @intCast(index);
                const request = try proposer.request(to, random);
                try pending.append(std.testing.allocator, .{ .request = .{ .from = node, .to = to, .value = request } });
            }
        }
    };
    const a = std.testing.allocator;
    var histories_with_a_decision: usize = 0;
    var histories_with_delayed_requests: usize = 0;
    var latest_decision_step: u64 = 0;

    for (0..schedules) |seed| {
        errdefer std.debug.print("QuePaxa reordered restart schedule voters={d} seed={d}\n", .{ voters, seed });
        var draws = std.Random.DefaultPrng.init(seed);
        const random = draws.random();
        const recovery_value = ticks + voters + 1;
        var submitted = try std.DynamicBitSetUnmanaged.initEmpty(a, recovery_value + 1);
        defer submitted.deinit(a);
        var wals: [voters]TestWal = @splat(.{ .allocator = a });
        defer for (&wals) |*wal| wal.deinit();
        var replicas: [voters]Replica = undefined;
        var opened: usize = 0;
        defer for (replicas[0..opened]) |*replica| replica.deinit();
        var proposers: [voters]Core.Proposer = undefined;
        var pending: std.ArrayListUnmanaged(Delivery) = .empty;
        defer pending.deinit(a);
        for (&replicas, &wals, &proposers, 0..) |*replica, *wal, *proposer, node| {
            replica.* = try Replica.open(a, wal, node + 1);
            opened += 1;
            submitted.set(node + 1);
            proposer.* = try Core.Proposer.init(id, @intCast(node), node + 1, replica);
            try Transport.broadcast(&pending, proposer, @intCast(node), random);
        }
        var chosen: ?u64 = null;

        for (0..ticks) |tick| {
            const node = random.uintLessThan(u8, replicas.len);
            // With seven destinations three broadcasts produce 21 requests
            // and up to 21 replies. Keep the saturated schedule for every
            // fourth seed and give the other histories time to deliver them.
            const events: u8 = if (voters >= 7 and seed % 4 != 0) 64 else 32;
            switch (random.uintLessThan(u8, events)) {
                0 => {
                    const reopened = try Replica.open(a, &wals[node], @as(u64, node) + 1);
                    replicas[node].deinit();
                    replicas[node] = reopened;
                    const value = tick + voters + 1;
                    submitted.set(value);
                    proposers[node] = try Core.Proposer.init(id, node, value, &replicas[node]);
                    // Requests and replies already in flight survive the restart.
                    try Transport.broadcast(&pending, &proposers[node], node, random);
                },
                1...2 => {
                    const proposer = &proposers[node];
                    if (proposer.decided != null) continue;
                    try Transport.broadcast(&pending, proposer, node, random);
                },
                3...30, 32...63 => {
                    if (pending.items.len == 0) continue;
                    switch (pending.swapRemove(random.uintLessThan(usize, pending.items.len))) {
                        .request => |delivery| {
                            const reply = try Core.Recorder.record(id, delivery.value, &replicas[delivery.to]);
                            try pending.append(a, .{ .reply = .{ .from = delivery.to, .to = delivery.from, .value = reply } });
                        },
                        .reply => |delivery| switch (try proposers[delivery.to].receive(delivery.from, delivery.value)) {
                            .decide => |value| {
                                try std.testing.expect(value < recovery_value and submitted.isSet(@intCast(value)));
                                try std.testing.expectEqual(chosen orelse value, value);
                                chosen = value;
                                latest_decision_step = @max(latest_decision_step, proposers[delivery.to].step);
                            },
                            .broadcast => {
                                const proposer = &proposers[delivery.to];
                                try Transport.broadcast(&pending, proposer, delivery.to, random);
                            },
                            .wait => {},
                        },
                    }
                },
                31 => {
                    if (pending.items.len == 0) continue;
                    _ = pending.swapRemove(random.uintLessThan(usize, pending.items.len));
                },
                else => unreachable,
            }
        }
        histories_with_a_decision += @intFromBool(chosen != null);

        // Preserve the highest-step undelivered request per destination.
        // Copying leaves the original schedule and random draws unchanged.
        var delayed: [voters]?Core.Request = @splat(null);
        for (pending.items) |packet| switch (packet) {
            .request => |request| {
                const previous = delayed[request.to];
                if (previous == null or previous.?.step < request.value.step)
                    delayed[request.to] = request.value;
            },
            .reply => {},
        };
        for (delayed) |packet| {
            if (packet != null) {
                histories_with_delayed_requests += 1;
                break;
            }
        }

        // Each surviving quorum starts from copies of the same durable
        // history. A recovery in one branch cannot teach another its value.
        for (1..@as(usize, 1) << voters) |mask| {
            if (@popCount(mask) != quorum) continue;
            errdefer std.debug.print("Cold majority mask={b}\n", .{mask});
            var members: [quorum]usize = undefined;
            var next_members: [quorum]usize = undefined;
            var count: usize = 0;
            for (0..voters) |offset| {
                const voter = (offset + seed) % voters;
                if (mask & (@as(usize, 1) << @intCast(voter)) == 0) {
                    next_members[offset - count] = voter;
                } else {
                    members[count] = voter;
                    count += 1;
                }
            }
            var cold_wals: [voters]TestWal = @splat(.{ .allocator = a });
            defer for (&cold_wals) |*wal| wal.deinit();
            const value = try Transport.recover(members, &wals, &cold_wals, recovery_value, random, null);
            try std.testing.expect(value == recovery_value or
                (value < recovery_value and submitted.isSet(@intCast(value))));
            if (chosen) |selected| try std.testing.expectEqual(selected, value);

            // Lose the decision announcement and all volatile proposer state.
            // The sole overlapping recorder can even be the old proposer,
            // reopened from disk. A different voter initiates recovery.
            for (members) |survivor| {
                errdefer std.debug.print("Sole surviving recorder={d}\n", .{survivor});
                next_members[quorum - 1] = survivor;
                for ([_]?*const [voters]?Core.Request{ null, &delayed }) |traffic| {
                    var next_wals: [voters]TestWal = @splat(.{ .allocator = a });
                    defer for (&next_wals) |*wal| wal.deinit();
                    var retry_draws = std.Random.DefaultPrng.init(seed ^ mask);
                    try std.testing.expectEqual(value, try Transport.recover(next_members, &cold_wals, &next_wals, recovery_value + 1, retry_draws.random(), traffic));
                }
            }
        }
    }
    // Require decisions deep enough in the protocol for the cold quorum
    // recovery checks to exercise later rounds.
    errdefer std.debug.print("voters={d} schedules={d} decisions={d} delayed={d} latest_step={d}\n", .{
        voters, schedules, histories_with_a_decision, histories_with_delayed_requests, latest_decision_step,
    });
    try std.testing.expect(histories_with_delayed_requests > 0);
    try std.testing.expect(histories_with_a_decision > schedules * 9 / 10);
    try std.testing.expect(latest_decision_step >= minimum_decision_step);
}

test "sparse decisions keep their payload positions across gaps, growth and cold recovery" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const cfg: Log.Config = .{ .node = 1, .group = 9, .epoch = 2, .members = .{1} };
    var wal = TestWal{ .allocator = a };
    defer wal.deinit();

    // Store payloads in reverse decision order. The first decision and the
    // last one refer to the same payload at position zero.
    const slots = 517;
    const first = Log.digest(1, "data");
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        var i: u64 = slots;
        while (i > 1) : (i -= 1) {
            const request = if (i == slots) 1 else i;
            const value = Log.digest(request, "data");
            try log.retain(value, request, "data");
            try log.learnFrom(1, try log.slot(i), value);
        }
        try std.testing.expectEqual(0, log.committed);
    }
    {
        var log = try Log.recover(a, &wal, cfg);
        defer log.deinit();
        try std.testing.expectEqual(@as(?u64, null), try log.receipt(1, first));
        try log.learnFrom(1, try log.slot(1), first);
        try std.testing.expectEqual(slots, log.committed);
    }
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    var hash: [32]u8 = @splat(0);
    for (1..slots + 1) |i| {
        const request = if (i == slots) 1 else i;
        const value = Log.digest(request, "data");
        try std.testing.expectEqual(@as(?u64, request), try log.receipt(request, value));
        hash = qp.membership.extend(hash, cfg.epoch, value);
    }
    try std.testing.expectEqual(hash, try log.prefixHash(slots));
    const last = (try log.next(a, slots - 1)).?;
    defer last.content.deinit(a);
    try std.testing.expectEqual(.duplicate, last.disposition);
    try std.testing.expectEqual(1, last.first_index);
}

test "historical receipt hashes survive a gap spanning multiple hash anchors and cold reopen" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const cfg: Log.Config = .{ .node = 1, .group = 7, .epoch = 3, .members = .{1} };
    var wal = TestWal{ .allocator = a };
    defer wal.deinit();
    const value = Log.digest(42, "repeat");
    const slots = 771;
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        try log.retain(value, 42, "repeat");
        var i: u64 = slots;
        while (i > 1) : (i -= 1) try log.learnFrom(1, try log.slot(i), value);
        try std.testing.expectError(error.AppliedIndexAheadOfLog, log.prefixHash(1));
        try log.learnFrom(1, try log.slot(1), value);
        try std.testing.expectEqual(slots, log.committed);
    }
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    var hash: [32]u8 = @splat(0);
    for (0..slots + 1) |i| {
        try std.testing.expectEqual(hash, try log.prefixHash(i));
        hash = qp.membership.extend(hash, cfg.epoch, value);
    }
}

test "historical result lookup crosses a sealed epoch within a hash anchor interval" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const cfg: Log.Config = .{ .node = 1, .group = 12, .epoch = 1, .members = .{1}, .ordered_membership = true };
    var old_wal = TestWal{ .allocator = a };
    defer old_wal.deinit();
    var fault = std.testing.FailingAllocator.init(a, .{});
    var old = try Log.create(fault.allocator(), &old_wal, cfg);
    defer old.deinit();
    const value = Log.digest(1, "command");
    try old.retain(value, 1, "command");
    const boundary = Log.digest(2, "boundary");
    try old.retain(boundary, 2, "boundary");
    for (1..257) |i| try old.learnFrom(1, try old.slot(i), value);
    const last_lsn = old_wal.lastLsn();
    fault.fail_index = fault.alloc_index;
    try std.testing.expectError(error.OutOfMemory, old.learnFrom(1, try old.slot(257), boundary));
    try std.testing.expectEqual(last_lsn, old_wal.lastLsn());
    try std.testing.expectEqual(@as(?u64, null), try old.receipt(2, boundary));
    fault.fail_index = std.math.maxInt(usize);
    try old.learnFrom(1, try old.slot(257), boundary);
    for (258..260) |i| try old.learnFrom(1, try old.slot(i), value);
    const bytes = try qp.membership.encode(a, 2, &.{2});
    defer a.free(bytes);
    const seal = Log.sealDigest(bytes);
    try old.retain(seal, 0, bytes);
    try old.learnFrom(1, try old.slot(260), seal);

    var successor_wal = TestWal{ .allocator = a };
    defer successor_wal.deinit();
    var installed = try Log.installSuccessor(a, &successor_wal, &old, 2, .{2});
    defer installed.deinit();
    for (261..517) |i| try installed.learnFrom(2, try installed.slot(i), if (i == 513) boundary else value);
    var reopened = try Log.recover(a, &successor_wal, installed.config);
    defer reopened.deinit();
    try std.testing.expectEqual(@as(?u64, 257), try reopened.receipt(2, boundary));
    try std.testing.expectError(error.RequestConflict, reopened.receipt(2, value));
    const duplicate = (try reopened.next(a, 512)).?;
    defer duplicate.content.deinit(a);
    try std.testing.expectEqual(.duplicate, duplicate.disposition);
    try std.testing.expectEqual(@as(u64, 257), duplicate.first_index);

    var hash: [32]u8 = @splat(0);
    for (1..517) |i| {
        const expected = switch (i) {
            257, 513 => boundary,
            260 => seal,
            else => value,
        };
        hash = qp.membership.extend(hash, if (i <= 260) 1 else 2, expected);
        try std.testing.expectEqual(hash, try reopened.prefixHash(i));
    }
}

test "a migrated snapshot fences historical slots and anchors retained receipt hashes" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const base: qp.membership.Anchor = .{ .index = 701, .hash = @splat(0x47) };
    const cfg: Log.Config = .{ .node = 10, .group = 3, .epoch = 1, .members = .{10}, .application = 41, .snapshot_base = base };
    try std.testing.expectError(error.InvalidConfiguration, cfg.genesisIdentity());
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    const value = Log.digest(90, "value");
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        try std.testing.expectEqual(base.index, try log.readUpperBound());
        try std.testing.expectError(error.SnapshotRequired, log.next(a, 0));
        try std.testing.expectError(error.HistoricalSlot, log.propose(base.index, value));
        try std.testing.expectError(error.HistoricalSlot, log.catchUp(10, try log.slot(base.index), value, 90, "value"));
        // Fill a gap across two hash strides with a non-aligned snapshot base.
        try log.retain(value, 90, "value");
        var index = base.index + 513;
        while (index > base.index) : (index -= 1)
            try log.learnFrom(10, try log.slot(index), value);
    }
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    try std.testing.expectEqual(@as(?u64, base.index + 1), try log.receipt(90, value));
    try std.testing.expectError(error.SnapshotRequired, log.prefixHash(base.index - 1));
    try std.testing.expectError(error.SnapshotRequired, log.committedPosition(base.index));
    try std.testing.expectError(error.AppliedIndexAheadOfLog, log.committedPosition(base.index + 514));
    var expected_hash = base.hash;
    for (0..514) |i| {
        try std.testing.expectEqual(expected_hash, try log.prefixHash(base.index + i));
        expected_hash = qp.membership.extend(expected_hash, 1, value);
    }
    var other = cfg;
    other.snapshot_base.?.hash[0] ^= 1;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &wal, other));
    try std.testing.expect(!std.mem.eql(u8, &cfg.peerKey(@splat(1)), &other.peerKey(@splat(1))));
    other.snapshot_base = null;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &wal, other));
}

test "sealed history archives discard recorder state and preserve inherited receipts" {
    const a = std.testing.allocator;
    const L = qp.ReplicaLog(1, TestWal);
    const config: L.Config = .{ .node = 1, .group = 4, .epoch = 1, .members = .{1}, .ordered_membership = true };
    var first_wal: TestWal = .{ .allocator = a };
    defer first_wal.deinit();
    var first = try L.create(a, &first_wal, config);
    defer first.deinit();
    const value = L.digest(9, "retained");
    try first.catchUp(1, try first.slot(1), value, 9, "retained");
    const first_seal = try qp.membership.encode(a, 2, &.{2});
    defer a.free(first_seal);
    try first.catchUp(1, try first.slot(2), L.sealDigest(first_seal), 0, first_seal);
    var second_wal: TestWal = .{ .allocator = a };
    defer second_wal.deinit();
    var second = try L.installSuccessor(a, &second_wal, &first, 2, .{2});
    defer second.deinit();
    var archive: TestWal = .{ .allocator = a };
    defer archive.deinit();
    try std.testing.expectError(error.ParentNotSealed, second.writeSealedArchive(a, &archive));
    try std.testing.expectEqual(0, archive.lastLsn());
    const vote: L.Request = .{ .slot = try second.slot(3), .step = 4, .proposal = .{ .value = L.digest(7, "unchosen"), .priority = 17, .author = 0 } };
    try second.retain(vote.proposal.value, 7, "unchosen");
    _ = try second.record(vote);
    // A repeated request from the inherited epoch retains its original
    // receipt even when it also occupies a slot in the archived epoch.
    try second.catchUp(2, vote.slot, value, 9, "retained");
    const final_seal = try qp.membership.encode(a, 3, &.{3});
    defer a.free(final_seal);
    try second.catchUp(2, try second.slot(4), L.sealDigest(final_seal), 0, final_seal);
    const sealed = (try second.handoffInfo(a)).anchor;
    try second.writeSealedArchive(a, &archive);
    try std.testing.expect(archive.lastLsn() < second_wal.lastLsn());

    for (1..archive.lastLsn()) |count| {
        var partial: TestWal = .{ .allocator = a };
        defer partial.deinit();
        for (archive.rows.items[0..count]) |frame| _ = try partial.append(frame);
        try std.testing.expectError(error.IncompleteHistoryArchive, L.recoverSealedArchive(a, &partial, second.config, sealed));
        try std.testing.expectError(error.ReplicaManifestMismatch, L.recover(a, &partial, second.config));
    }
    try std.testing.expectError(error.ExistingReplicaLog, second.writeSealedArchive(a, &archive));
    try std.testing.expectError(error.ReplicaManifestMismatch, L.recover(a, &archive, second.config));
    var wrong = sealed;
    wrong.hash[0] ^= 1;
    try std.testing.expectError(error.ReplicaManifestMismatch, L.recoverSealedArchive(a, &archive, second.config, wrong));

    var reopened = try L.recoverSealedArchive(a, &archive, second.config, sealed);
    defer reopened.deinit();
    try std.testing.expectEqual(sealed, (try reopened.handoffInfo(a)).anchor);
    try std.testing.expectEqual(@as(?u64, 1), try reopened.receipt(9, value));
    try std.testing.expectError(error.ConfigurationSealed, reopened.readUpperBound());
    try std.testing.expectError(error.ConfigurationSealed, reopened.record(vote));
    try std.testing.expectError(error.ConfigurationSealed, reopened.retain(vote.proposal.value, 7, "unchosen"));
    try std.testing.expectError(error.MissingPayload, reopened.fetch(a, vote.proposal.value));
    const repeated = (try reopened.next(a, 2)).?;
    defer repeated.content.deinit(a);
    try std.testing.expectEqual(2, repeated.slot.configuration);
    try std.testing.expectEqual(.duplicate, repeated.disposition);
    var new_wal: TestWal = .{ .allocator = a };
    defer new_wal.deinit();
    var successor = try L.installSuccessor(a, &new_wal, &reopened, 3, .{3});
    defer successor.deinit();
    try std.testing.expectEqual(sealed.hash, try successor.prefixHash(sealed.index));
    try std.testing.expectEqual(@as(?u64, 1), try successor.receipt(9, value));
}

test "snapshot-compacted history authenticates receipts and retains replay after the cut" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 4, .epoch = 1, .members = .{1}, .ordered_membership = true };
    var first_wal: TestWal = .{ .allocator = a };
    defer first_wal.deinit();
    var first = try Log.create(a, &first_wal, config);
    defer first.deinit();
    const command: *const [8192]u8 = &@as([8192]u8, @splat(42));
    const pruned = Log.digest(9, command);
    const repeated = Log.digest(12, "repeat in the suffix");
    try first.catchUp(1, try first.slot(1), pruned, 9, command);
    try first.catchUp(1, try first.slot(2), repeated, 12, "repeat in the suffix");
    const first_seal = try qp.membership.encode(a, 2, &.{2});
    defer a.free(first_seal);
    try first.catchUp(1, try first.slot(3), Log.sealDigest(first_seal), 0, first_seal);

    var second_wal: TestWal = .{ .allocator = a };
    defer second_wal.deinit();
    var second = try Log.installSuccessor(a, &second_wal, &first, 2, .{2});
    defer second.deinit();
    const conflict = Log.digest(9, "conflicting identity");
    try second.catchUp(2, try second.slot(4), conflict, 9, "conflicting identity");
    try second.catchUp(2, try second.slot(5), repeated, 12, "repeat in the suffix");
    const compaction: Log.Compaction = .{
        .snapshot = .{ .index = 4, .hash = try second.prefixHash(4) },
        .key = @splat(51),
    };
    {
        var voter_wal: TestWal = .{ .allocator = a };
        defer voter_wal.deinit();
        const cut = try second.writeCompactedVoter(a, &voter_wal, compaction);
        var voter = try Log.recoverCompactedVoter(a, &voter_wal, second.config, cut, compaction);
        defer voter.deinit();
        try voter.confirmCompactedApplication(compaction.snapshot);
        try std.testing.expectEqual(@as(u64, 5), try voter.readUpperBound());
        const inherited = (try voter.committedRequest(9)).?;
        try std.testing.expectEqual(@as(u64, 1), inherited.index);
        try std.testing.expectEqual(pruned, inherited.value);
    }
    const plan: [32]u8 = @splat(6);
    const final_seal = try qp.membership.encodePlanned(a, 3, &.{3}, plan);
    defer a.free(final_seal);
    try second.catchUp(2, try second.slot(6), Log.sealDigest(final_seal), 0, final_seal);
    const sealed = (try second.handoffInfo(a)).anchor;
    var archive: TestWal = .{ .allocator = a };
    defer archive.deinit();
    var wrong = compaction;
    wrong.snapshot.hash[0] ^= 1;
    try std.testing.expectError(error.WrongPredecessorHistory, second.writeCompactedArchive(a, &archive, wrong));
    try std.testing.expectEqual(0, archive.lastLsn());
    try second.writeCompactedArchive(a, &archive, compaction);
    var compact_records: usize = 0;
    for (archive.rows.items) |row| {
        try std.testing.expect(row.len < command.len);
        if (std.mem.startsWith(u8, row, "QPC1")) compact_records += 1;
    }
    try std.testing.expectEqual(2, compact_records);
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &archive, second.config));
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverSealedArchive(a, &archive, second.config, sealed));
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverCompactedArchive(a, &archive, second.config, sealed, wrong));
    wrong = compaction;
    wrong.key[0] ^= 1;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverCompactedArchive(a, &archive, second.config, sealed, wrong));

    const tampered_record = archive.rows.items[1];
    try std.testing.expect(std.mem.startsWith(u8, tampered_record, "QPC1"));
    tampered_record[36] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedArchive(a, &archive, second.config, sealed, compaction));
    tampered_record[36] ^= 1;

    var reopened = try Log.recoverCompactedArchive(a, &archive, second.config, sealed, compaction);
    defer reopened.deinit();
    try std.testing.expectEqual(sealed, (try reopened.handoffInfo(a)).anchor);
    try std.testing.expectEqual(@as(?[32]u8, plan), try reopened.successorPlanDigest(a));
    try reopened.authorizeHandoff(a, 3);
    try std.testing.expectError(error.ConfigurationSealed, reopened.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 1), try reopened.receipt(9, pruned));
    try std.testing.expectError(error.RequestConflict, reopened.receipt(9, conflict));
    try std.testing.expectError(error.SnapshotRequired, reopened.next(a, 0));
    try std.testing.expectError(error.SnapshotRequired, reopened.next(a, 3));
    try std.testing.expectEqual(compaction.snapshot.hash, try reopened.prefixHash(compaction.snapshot.index));
    const Fingerprint = struct {
        fn extract(bytes: []const u8) !?Log.RequestFingerprint {
            return if (bytes.len == 8192) @as(Log.RequestFingerprint, @splat(0)) else null;
        }
        fn fail(_: []const u8) !?Log.RequestFingerprint {
            return error.UnexpectedPayloadRead;
        }
    };
    try std.testing.expectError(error.SnapshotRequired, reopened.requestFingerprint(a, pruned, Fingerprint.extract));
    var richer = compaction;
    richer.fingerprint = Fingerprint.extract;
    var fingerprint_wal: TestWal = .{ .allocator = a };
    defer fingerprint_wal.deinit();
    try second.writeCompactedArchive(a, &fingerprint_wal, richer);
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverCompactedArchive(a, &fingerprint_wal, second.config, sealed, compaction));
    const signed_record = fingerprint_wal.rows.items[1];
    try std.testing.expect(std.mem.startsWith(u8, signed_record, "QPC2"));
    signed_record[53] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedArchive(a, &fingerprint_wal, second.config, sealed, richer));
    signed_record[53] ^= 1;
    const absent_pos = for (fingerprint_wal.rows.items, 0..) |row, i| {
        if (std.mem.startsWith(u8, row, "QPC3")) break i;
    } else return error.MissingAbsentFingerprintRecord;
    const absent_record = fingerprint_wal.rows.items[absent_pos];
    try std.testing.expectEqual(signed_record.len - 33, absent_record.len);
    absent_record[absent_record.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedArchive(a, &fingerprint_wal, second.config, sealed, richer));
    absent_record[absent_record.len - 1] ^= 1;
    {
        // Before QPC3, authenticated absence used the QPC2 frame with
        // both its presence flag and its fingerprint field set to zero.
        const Mac = std.crypto.auth.hmac.sha2.HmacSha256;
        const legacy = try a.alloc(u8, signed_record.len);
        defer a.free(legacy);
        @memset(legacy, 0);
        const identity_len = absent_record.len - Mac.mac_length;
        @memcpy(legacy[0..identity_len], absent_record[0..identity_len]);
        legacy[3] = '2';
        var record_key = Mac.init(&richer.key);
        record_key.update("QuePaxa snapshot-compacted history archive v1");
        record_key.update(fingerprint_wal.rows.items[0]);
        const key = record_key.finalResult();
        const tag_start = legacy.len - Mac.mac_length;
        Mac.create(legacy[tag_start..][0..Mac.mac_length], legacy[0..tag_start], &key);
        fingerprint_wal.rows.items[absent_pos] = legacy;
        defer fingerprint_wal.rows.items[absent_pos] = absent_record;
        var legacy_archive = try Log.recoverCompactedArchive(a, &fingerprint_wal, second.config, sealed, richer);
        defer legacy_archive.deinit();
        try std.testing.expectEqual(null, try legacy_archive.requestFingerprint(a, conflict, Fingerprint.fail));
    }
    var fingerprint_archive = try Log.recoverCompactedArchive(a, &fingerprint_wal, second.config, sealed, richer);
    defer fingerprint_archive.deinit();
    try std.testing.expectEqual(@as(?Log.RequestFingerprint, @as(Log.RequestFingerprint, @splat(0))), try fingerprint_archive.requestFingerprint(a, pruned, Fingerprint.fail));
    try std.testing.expectEqual(null, try fingerprint_archive.requestFingerprint(a, conflict, Fingerprint.fail));
    try std.testing.expectEqual(1, fingerprint_archive.compacted_fingerprints.items.len);

    var recopied: TestWal = .{ .allocator = a };
    defer recopied.deinit();
    try std.testing.expectError(error.ArchiveFingerprintRequired, fingerprint_archive.writeCompactedArchive(a, &recopied, compaction));
    try std.testing.expectEqual(0, recopied.lastLsn());
    try fingerprint_archive.writeCompactedArchive(a, &recopied, richer);
    var recovered_copy = try Log.recoverCompactedArchive(a, &recopied, second.config, sealed, richer);
    defer recovered_copy.deinit();
    try std.testing.expectEqual(@as(?Log.RequestFingerprint, @as(Log.RequestFingerprint, @splat(0))), try recovered_copy.requestFingerprint(a, pruned, Fingerprint.fail));
    try std.testing.expectEqual(null, try recovered_copy.requestFingerprint(a, conflict, Fingerprint.fail));
    const Link = struct {
        log: *Log,
        fail: bool = true,
        singles: usize = 0,
        pages: usize = 0,

        const Page = struct {
            entries: struct { count: u8 } = .{ .count = 0 },
            batch: [2]Log.CompactedHistoryEntry = undefined,
            cursor: usize = 0,

            pub fn next(self: *Page, group: u64, index: u64) !Log.CompactedHistoryEntry {
                const entry = self.batch[self.cursor];
                self.cursor += 1;
                try std.testing.expectEqual(group, entry.slot.group);
                try std.testing.expectEqual(index, entry.slot.index);
                return entry;
            }

            pub fn deinit(self: *Page, alloc: std.mem.Allocator) void {
                for (self.batch[0..self.entries.count]) |entry| entry.deinit(alloc);
            }
        };

        pub fn handoffInfo(self: *@This(), alloc: std.mem.Allocator) !Log.History {
            return self.log.handoffInfo(alloc);
        }

        pub fn next(self: *@This(), alloc: std.mem.Allocator, after: u64) !?Log.Entry {
            return self.log.next(alloc, after);
        }

        pub fn compactedHistoryEntry(self: *@This(), alloc: std.mem.Allocator, index: u64) !Log.CompactedHistoryEntry {
            self.singles += 1;
            return self.log.compactedHistoryEntry(alloc, index);
        }

        pub fn compactedHistoryRange(self: *@This(), alloc: std.mem.Allocator, start: u64, upper: u64) !Page {
            if (start == 3) return error.HandoffHistoryEntryExceedsRange;
            if (start == 4 and self.fail) return error.Disconnected;
            if (start == 6) return error.HandoffCompactedHistoryRangeUnsupported;
            var page: Page = .{};
            errdefer page.deinit(alloc);
            while (page.entries.count < page.batch.len and start + page.entries.count <= upper) {
                const i = page.entries.count;
                page.batch[i] = try self.log.compactedHistoryEntry(alloc, start + i);
                page.entries.count += 1;
            }
            self.pages += 1;
            return page;
        }
    };
    var link: Link = .{ .log = &fingerprint_archive };
    var successor_wal: TestWal = .{ .allocator = a };
    defer successor_wal.deinit();
    var config3 = second.config;
    config3.node = 3;
    config3.members = .{3};
    config3.epoch = 3;
    config3.parent = sealed;
    try std.testing.expectError(error.Disconnected, Log.installCompactedSuccessor(a, &successor_wal, &link, config3, plan, richer));
    const packed_fingerprint = successor_wal.rows.items[1];
    const packed_absence = successor_wal.rows.items[2];
    try std.testing.expectEqualStrings("QPK2", packed_fingerprint[0..4]);
    try std.testing.expectEqualStrings("QPK1", packed_absence[0..4]);
    try std.testing.expectEqual(116, packed_fingerprint.len);
    try std.testing.expectEqual(84, packed_absence.len);
    for ([_]usize{ 36, 52 }) |offset| {
        packed_fingerprint[offset] ^= 1;
        try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedSuccessor(a, &successor_wal, config3, plan, richer));
        packed_fingerprint[offset] ^= 1;
    }
    std.mem.swap([]u8, &successor_wal.rows.items[1], &successor_wal.rows.items[2]);
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedSuccessor(a, &successor_wal, config3, plan, richer));
    std.mem.swap([]u8, &successor_wal.rows.items[1], &successor_wal.rows.items[2]);
    try std.testing.expectError(error.IncompleteHandoff, Log.recoverCompactedSuccessor(a, &successor_wal, config3, plan, richer));
    try std.testing.expectEqual(1, link.pages);
    try std.testing.expectEqual(1, link.singles);
    link.fail = false;
    {
        var successor = try Log.installCompactedSuccessor(a, &successor_wal, &link, config3, plan, richer);
        defer successor.deinit();
        try std.testing.expectEqual(2, link.pages);
        try std.testing.expectEqual(2, link.singles);
        try std.testing.expectError(error.SnapshotRequired, successor.readUpperBound());
        try std.testing.expectError(error.SnapshotRequired, successor.confirmCompactedApplication(richer.snapshot));
        var invalid = sealed;
        invalid.hash[0] ^= 1;
        try std.testing.expectError(error.WrongPredecessorHistory, successor.confirmCompactedApplication(invalid));
        try successor.confirmCompactedApplication(sealed);
        try std.testing.expectEqual(sealed.index, try successor.readUpperBound());
        const next_slot = try successor.slot(sealed.index + 1);
        try std.testing.expectError(error.MissingPayload, successor.propose(next_slot.index, pruned));
        try successor.retain(conflict, 9, "conflicting identity");
        try std.testing.expectEqual(null, try successor.requestFingerprint(a, conflict, Fingerprint.fail));
        try successor.catchUp(3, next_slot, pruned, 9, command);
        try std.testing.expectEqual(try Fingerprint.extract(command), try successor.requestFingerprint(a, pruned, Fingerprint.fail));
        try std.testing.expectEqual(1, successor.compacted_fingerprints.items.len);
        const rehydrated = (try successor.next(a, sealed.index)).?;
        defer rehydrated.content.deinit(a);
        try std.testing.expectEqual(.duplicate, rehydrated.disposition);
        try std.testing.expectEqual(1, rehydrated.first_index);
    }
    try std.testing.expectError(error.WrongSuccessor, Log.recoverCompactedSuccessor(a, &successor_wal, config3, @splat(1), richer));
    var recovered_successor = try Log.recoverCompactedSuccessor(a, &successor_wal, config3, plan, richer);
    defer recovered_successor.deinit();
    try std.testing.expectError(error.SnapshotRequired, recovered_successor.readUpperBound());
    try recovered_successor.confirmCompactedApplication(sealed);
    try std.testing.expectEqual(sealed.index + 1, try recovered_successor.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 1), try recovered_successor.receipt(9, pruned));
    const reads_before_retry = successor_wal.reads;
    try std.testing.expectEqual(try Fingerprint.extract(command), try recovered_successor.requestFingerprint(a, pruned, Fingerprint.fail));
    try std.testing.expectEqual(null, try recovered_successor.requestFingerprint(a, conflict, Fingerprint.fail));
    try std.testing.expectEqual(reads_before_retry, successor_wal.reads);
    try std.testing.expectEqual(1, recovered_successor.compacted_fingerprints.items.len);
    const duplicate = (try reopened.next(a, compaction.snapshot.index)).?;
    defer duplicate.content.deinit(a);
    try std.testing.expectEqual(.duplicate, duplicate.disposition);
    try std.testing.expectEqual(2, duplicate.first_index);
    try std.testing.expectEqualStrings("repeat in the suffix", duplicate.content.bytes());
    try std.testing.expect((try reopened.executedCommand(duplicate.slot.index, duplicate.content.bytes())) == null);
    const epoch_boundary = (try reopened.next(a, 2)).?;
    defer epoch_boundary.content.deinit(a);
    try std.testing.expectEqual(1, epoch_boundary.slot.configuration);
    try std.testing.expectEqual(.reconfigure, epoch_boundary.disposition);
    var prior: [32]u8 = @splat(0);
    for (1..sealed.index + 1) |index| {
        const position = try reopened.extendCommittedPrefix(index, prior);
        const original = try second.committedPosition(index);
        try std.testing.expectEqual(original.value, position.value);
        try std.testing.expectEqual(try second.prefixHash(index), position.hash);
        prior = position.hash;
    }
}

test "command backup preserves opaque, slot-bound and windowed decisions" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .application = 42,
        .ordered_membership = true,
        .incarnation = @splat(19),
    };
    var source_wal: TestWal = .{ .allocator = a };
    defer source_wal.deinit();
    var source = try Log.create(a, &source_wal, config);
    defer source.deinit();
    const request = Log.windowedRequest(2, 9);
    const slot_request = Log.slotBoundRequest(2, 10);
    try source.catchUp(2, try source.slot(1), Log.digest(request, "opaque"), request, "opaque");
    try source.catchUp(2, try source.slot(2), Log.slotBoundDigest(slot_request, "slot"), slot_request, "slot");
    try source.catchUp(2, try source.slot(3), Log.windowedDigest(request, "windowed"), request, "windowed");
    const pin = try source.pinVoterRewrite(null);
    const limit = 3 * qp.BackupCommand.header_size + "opaqueslotwindowed".len;
    var backup: std.Io.Writer.Allocating = .init(a);
    defer backup.deinit();
    const Probe = struct {
        remaining: u64,

        pub fn isCancelled(self: *@This()) bool {
            if (self.remaining == 0) return true;
            self.remaining -= 1;
            return false;
        }
    };
    // Stop first during replay and then after streaming one record. Neither
    // cancellation may consume the pin or change the committed prefix.
    var replay = Probe{ .remaining = 1 };
    try std.testing.expectError(error.Canceled, pin.writeCommittedCommandsCancelable(a, &backup.writer, limit, &replay));
    try std.testing.expectEqual(0, backup.written().len);
    var export_probe = Probe{ .remaining = pin.lsn + 1 };
    try std.testing.expectError(error.Canceled, pin.writeCommittedCommandsCancelable(a, &backup.writer, limit, &export_probe));
    try std.testing.expectEqual(qp.BackupCommand.header_size + "opaque".len, backup.written().len);
    backup.writer.end = 0;
    try std.testing.expectEqual(limit, try pin.writeCommittedCommands(a, &backup.writer, limit));
    try std.testing.expectEqual(request, std.mem.readInt(u128, backup.written()[0..16], .big));
    try std.testing.expectEqual("opaque".len, std.mem.readInt(u32, backup.written()[16..20], .big));

    var restored_wal: TestWal = .{ .allocator = a };
    defer restored_wal.deinit();
    var restored_config = config;
    restored_config.node = 2;
    var restored = try Log.create(a, &restored_wal, restored_config);
    defer restored.deinit();
    var records: []const u8 = backup.written();
    for ([_]qp.BackupCommand.Kind{ .command, .slot_bound, .windowed }, 1..) |kind, index| {
        const record = (try qp.BackupCommand.next(&records)).?;
        try std.testing.expectEqual(kind, record.kind);
        try restored.catchUp(2, try restored.slot(index), record.digest(), record.request, record.bytes);
        try std.testing.expectEqual(try source.prefixHash(index), try restored.prefixHash(index));
    }
    try std.testing.expectEqual(null, try qp.BackupCommand.next(&records));
    try std.testing.expectEqual(@as(?u64, 1), try restored.receipt(request, Log.digest(request, "opaque")));
    try std.testing.expect(try restored.matchesCommittedSlotBound(2, Log.slotBoundDigest(slot_request, "slot")));
    try std.testing.expectEqual(Log.RequestReceipt{ .index = 3, .value = Log.windowedDigest(request, "windowed") }, (try restored.committedWindowedRequest(request)).?);

    var first_header = backup.written()[0..qp.BackupCommand.header_size].*;
    var invalid: []const u8 = &first_header;
    try std.testing.expectError(error.InvalidBackupCommand, qp.BackupCommand.next(&invalid));
    first_header[16] |= 0xc0;
    try std.testing.expectError(error.InvalidBackupCommand, qp.BackupCommand.next(&invalid));
}

test "a pipelined windowed vote shares durability and fences predecessor retries" {
    const PipelinedWal = struct {
        inner: TestWal,
        pipelined_appends: usize = 0,
        lose_reply: bool = false,

        pub fn lastLsn(self: *@This()) u64 {
            return self.inner.lastLsn();
        }
        pub fn readAt(self: *@This(), allocator: std.mem.Allocator, lsn: u64) @TypeOf(self.inner.readAt(allocator, lsn)) {
            return self.inner.readAt(allocator, lsn);
        }
        pub fn appendAt(self: *@This(), lsn: u64, bytes: []const u8) !u64 {
            return self.inner.appendAt(lsn, bytes);
        }
        pub fn append(self: *@This(), bytes: []const u8) !u64 {
            return self.inner.append(bytes);
        }
        pub fn sync(self: *@This(), durable: bool) !void {
            return self.inner.sync(durable);
        }
        pub fn appendSyncedTriple(self: *@This(), first: []const u8, second: []const u8, third: []const u8) !u64 {
            const lsn = try self.inner.append(first);
            _ = try self.inner.append(second);
            _ = try self.inner.append(third);
            try self.inner.sync(true);
            self.pipelined_appends += 1;
            if (self.lose_reply) return error.LostAcknowledgement;
            return lsn;
        }
    };
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, PipelinedWal);
    const config: Log.Config = .{ .node = 2, .group = 7, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true, .incarnation = @splat(21) };
    var wal: PipelinedWal = .{ .inner = .{ .allocator = a } };
    defer wal.inner.deinit();
    const first = Log.windowedRequest(0, 11);
    const first_value = Log.windowedDigest(first, "first command");
    const second = Log.windowedRequest(1, 12);
    const second_value = Log.windowedDigest(second, "second command");
    {
        var follower = try Log.create(a, &wal, config);
        defer follower.deinit();
        try follower.retain(first_value, first, "first command");
        const vote: Log.Request = .{ .slot = try follower.slot(2), .step = 4, .proposal = .{ .value = second_value, .priority = 1, .author = 0 } };
        wal.lose_reply = true;
        try std.testing.expectError(error.LostAcknowledgement, follower.recordWithPredecessor(
            1,
            vote,
            .{ .value = second_value, .request = second, .bytes = "second command" },
            first_value,
        ));
        try std.testing.expectEqual(@as(usize, 1), wal.pipelined_appends);
        try std.testing.expectError(error.RecoveryRequired, follower.readUpperBound());
    }
    wal.lose_reply = false;
    {
        var follower = try Log.recover(a, &wal, config);
        defer follower.deinit();
        try std.testing.expectEqual(Log.RequestReceipt{ .index = 1, .value = first_value }, (try follower.committedWindowedRequest(first)).?);
        try std.testing.expectEqual(@as(?u256, second_value), try follower.recordedValue(try follower.slot(2)));
        const duplicate = Log.windowedDigest(second, "different command");
        const vote: Log.Request = .{ .slot = try follower.slot(3), .step = 4, .proposal = .{ .value = duplicate, .priority = 1, .author = 0 } };
        try std.testing.expectError(error.RequestAlreadyCommitted, follower.recordWithPredecessor(
            1,
            vote,
            .{ .value = duplicate, .request = second, .bytes = "different command" },
            second_value,
        ));
        try std.testing.expectEqual(@as(usize, 1), wal.pipelined_appends);
    }
    var reopened = try Log.recover(a, &wal, config);
    defer reopened.deinit();
    try std.testing.expectEqual(Log.RequestReceipt{ .index = 2, .value = second_value }, (try reopened.committedWindowedRequest(second)).?);
    try std.testing.expectEqual(null, try reopened.recordedValue(try reopened.slot(3)));

    const frame = for (wal.inner.rows.items) |row| {
        if (std.mem.startsWith(u8, row, "QPB3")) break row;
    } else return error.MissingPayload;
    frame[0..4].* = "QPB1".*;
    try std.testing.expectError(error.InvalidConsensusRecord, reopened.fetch(a, first_value));
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recover(a, &wal, config));
}

test "a staged payload at a page boundary survives lost sync without inventing a decision" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 7, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true, .incarnation = @splat(18) };
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    const command = "same command";
    const next = 129;
    const request = Log.windowedRequest(0, next);
    const value = Log.windowedDigest(request, command);
    {
        var fault = std.testing.FailingAllocator.init(a, .{});
        var log = try Log.create(fault.allocator(), &wal, config);
        defer log.deinit();
        for (1..next) |i| {
            const previous = Log.windowedRequest(0, i);
            try log.catchUp(2, try log.slot(i), Log.windowedDigest(previous, command), previous, command);
        }
        const slot = try log.slot(next);
        const before = wal.lastLsn();
        fault.fail_index = fault.alloc_index;
        try std.testing.expectError(error.OutOfMemory, log.catchUp(2, slot, value, request, command));
        try std.testing.expectEqual(before, wal.lastLsn());
        try std.testing.expectEqual(null, try log.committedWindowedRequest(request));
        fault.fail_index = std.math.maxInt(usize);

        // MemoryWal appends and syncs one frame at a time. Only the payload
        // reached disk, and no other operation can proceed until replay.
        wal.fail_sync = true;
        try std.testing.expectError(error.SyncFailure, log.catchUp(2, slot, value, request, command));
        try std.testing.expectEqual(before + 1, wal.lastLsn());
        try std.testing.expectError(error.RecoveryRequired, log.catchUp(2, slot, value, request, command));
        wal.fail_sync = false;
    }
    const staged = wal.lastLsn();
    {
        var log = try Log.recover(a, &wal, config);
        defer log.deinit();
        try std.testing.expectEqual(null, try log.committedWindowedRequest(request));
        try log.catchUp(2, try log.slot(next), value, request, command);
        try std.testing.expectEqual(staged + 1, wal.lastLsn());
    }
    var recovered = try Log.recover(a, &wal, config);
    defer recovered.deinit();
    try recovered.catchUp(2, try recovered.slot(next), value, request, command);
    try std.testing.expectEqual(staged + 1, wal.lastLsn());
    for (1..next + 1) |i| {
        const key = Log.windowedRequest(0, i);
        const receipt = (try recovered.committedWindowedRequest(key)).?;
        try std.testing.expectEqual(i, receipt.index);
        try std.testing.expectEqual(Log.windowedDigest(key, command), receipt.value);
        const content = try recovered.fetch(a, receipt.value);
        defer content.deinit(a);
        try std.testing.expectEqual(key, content.request);
        try std.testing.expectEqualSlices(u8, command, content.bytes());
    }
}

test "windowed receipt index preserves keys across growth and cold replay" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 7, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true, .incarnation = @splat(19) };
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    const count = 97;
    {
        var source = try Log.create(a, &wal, config);
        defer source.deinit();
        for (1..count + 1) |nonce| {
            const request = Log.windowedRequest(0, nonce);
            const value = Log.windowedDigest(request, "same command");
            try source.catchUp(2, try source.slot(nonce), value, request, "same command");
        }
    }
    var recovered = try Log.recover(a, &wal, config);
    defer recovered.deinit();
    for (1..count + 1) |index| {
        const request = Log.windowedRequest(0, index);
        const expected: Log.RequestReceipt = .{ .index = index, .value = Log.windowedDigest(request, "same command") };
        try std.testing.expectEqual(expected, (try recovered.committedWindowedRequest(request)).?);
        try std.testing.expectEqual(null, try recovered.committedRequest(request));
    }
}

test "windowed commands recheck the ordered slot and survive cold compaction" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const base = Log.retry_window_slots - 1;
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .application = 42,
        .ordered_membership = true,
        .incarnation = @splat(19),
        .snapshot_base = .{ .index = base, .hash = @splat(41) },
    };
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    var source = try Log.create(a, &wal, config);
    defer source.deinit();

    const delayed = Log.windowedRequest(0, 71);
    const delayed_value = Log.windowedDigest(delayed, "delayed");
    try std.testing.expectEqual(@as(?Log.RequestReceipt, null), try source.committedWindowedRequest(delayed));
    try source.retain(delayed_value, delayed, "delayed");

    const live = Log.windowedRequest(base, 72);
    const live_value = Log.windowedDigest(live, "live");
    const live_key: qp.WindowedKey = .{ .group = config.group, .incarnation = config.incarnation.?, .request = live };
    var wrong_scope = live_key;
    wrong_scope.group += 1;
    try std.testing.expectError(error.WrongRequestScope, source.proposeWindowedAfter(base, wrong_scope, "live"));
    wrong_scope = live_key;
    wrong_scope.incarnation[0] ^= 1;
    try std.testing.expectError(error.WrongRequestScope, source.scopedWindowedReceipt(wrong_scope));
    const future = Log.windowedRequest(base + 1, 73);
    try std.testing.expectError(error.RequestFromFuture, source.proposeWithPayload(base + 1, Log.windowedDigest(future, "future"), future, "future"));
    try std.testing.expectError(error.PrefixChanged, source.proposeWindowedAfter(base - 1, live_key, "live"));
    const proposed = (try source.proposeWindowedAfter(base, live_key, "live")).proposal;
    try std.testing.expectEqual(base + 1, proposed.pending.slot.index);
    try std.testing.expectEqual(live_value, proposed.requested_value);
    const competing = (try source.proposeWindowedAfter(base, live_key, "different")).proposal;
    try std.testing.expectEqual(live_value, competing.pending.proposal.value);
    try std.testing.expectEqual(Log.windowedDigest(live, "different"), competing.requested_value);
    try source.catchUp(2, try source.slot(base + 1), live_value, live, "live");
    try std.testing.expectEqualDeep(Log.ConditionalPayloadProposal{ .committed = base + 1 }, try source.proposeWindowedAfter(base + 1, live_key, "live"));
    try std.testing.expectError(error.RequestConflict, source.proposeWindowedAfter(base + 1, live_key, "different"));

    const next_slot = try source.slot(base + 2);
    try std.testing.expectError(error.RequestExpired, source.recordWithContent(.{
        .slot = next_slot,
        .step = 4,
        .proposal = .{ .value = delayed_value, .priority = 1, .author = source.local },
    }, null));
    try std.testing.expectError(error.RequestExpired, source.catchUp(2, next_slot, delayed_value, delayed, "delayed"));
    try std.testing.expectError(error.RequestAlreadyCommitted, source.proposeWithPayload(next_slot.index, Log.windowedDigest(live, "different"), live, "different"));

    const expiring = Log.windowedRequest(2, 73);
    const expiring_value = Log.windowedDigest(expiring, "expiring");
    try source.catchUp(2, next_slot, expiring_value, expiring, "expiring");
    try std.testing.expectEqual(Log.RequestReceipt{ .index = next_slot.index, .value = expiring_value }, (try source.committedWindowedRequest(expiring)).?);

    // Equal bits in an opaque request are distinct from the windowed ID.
    const last_slot = try source.slot(next_slot.index + 1);
    const legacy_value = Log.digest(live, "opaque");
    try source.catchUp(2, last_slot, legacy_value, live, "opaque");
    try std.testing.expectEqual(@as(?u64, last_slot.index), try source.receipt(live, legacy_value));
    try std.testing.expectEqual(Log.RequestReceipt{ .index = base + 1, .value = live_value }, (try source.committedWindowedRequest(live)).?);
    try std.testing.expectError(error.RequestExpired, source.committedWindowedRequest(expiring));
    try std.testing.expect(!try source.windowedOutcomeExpiredAt(next_slot.index, next_slot.index));
    try std.testing.expect(try source.windowedOutcomeExpiredAt(next_slot.index, last_slot.index));
    try std.testing.expect(!try source.windowedOutcomeExpiredAt(base + 1, last_slot.index));
    try std.testing.expect(!try source.windowedOutcomeExpiredAt(last_slot.index, last_slot.index));
    try std.testing.expectError(error.AppliedIndexAheadOfLog, source.windowedOutcomeExpiredAt(next_slot.index, last_slot.index + 1));

    const options: Log.Compaction = .{ .snapshot = .{ .index = last_slot.index, .hash = try source.prefixHash(last_slot.index) }, .key = @splat(29) };
    var compacted: TestWal = .{ .allocator = a };
    defer compacted.deinit();
    const cut = try source.writeCompactedVoter(a, &compacted, options);
    const expired_frame = for (compacted.rows.items) |frame| {
        if (std.mem.startsWith(u8, frame, "QPE1")) break frame;
    } else return error.MissingExpiredWindowRecord;
    expired_frame[36] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedVoter(a, &compacted, config, cut, options));
    expired_frame[36] ^= 1;
    var cold = try Log.recoverCompactedVoter(a, &compacted, config, cut, options);
    defer cold.deinit();
    try cold.confirmCompactedApplication(options.snapshot);
    try std.testing.expectEqual(Log.RequestReceipt{ .index = base + 1, .value = live_value }, (try cold.committedWindowedRequest(live)).?);
    try std.testing.expectEqual(@as(?u64, last_slot.index), try cold.receipt(live, legacy_value));
    try std.testing.expectError(error.RequestExpired, cold.committedWindowedRequest(delayed));
    try std.testing.expectError(error.RequestExpired, cold.committedWindowedRequest(expiring));
    try std.testing.expect(try cold.windowedOutcomeExpiredAt(next_slot.index, last_slot.index));
    try std.testing.expectEqual(try source.prefixHash(cut.index), try cold.prefixHash(cut.index));
    try std.testing.expectEqual(expiring_value, (try cold.committedPosition(next_slot.index)).value);
    try std.testing.expectError(error.SnapshotRequired, cold.fetch(a, expiring_value));
    const expired_history = try cold.compactedVoterHistoryEntry(a, next_slot.index);
    defer expired_history.deinit(a);
    try std.testing.expect(expired_history.payload == .compacted);
    try std.testing.expectEqual(.expired_windowed, std.meta.activeTag(expired_history.payload.compacted));
    try std.testing.expectEqual(Log.windowedRequest(2, 0), expired_history.request);
    const replay = (try cold.next(a, base)).?;
    defer replay.content.deinit(a);
    try std.testing.expectEqual(.execute, replay.disposition);
    try std.testing.expectEqualStrings("live", replay.content.bytes());

    var lagging_config = config;
    lagging_config.node = 2;
    var lagging_wal: TestWal = .{ .allocator = a };
    defer lagging_wal.deinit();
    var lagging = try Log.create(a, &lagging_wal, lagging_config);
    defer lagging.deinit();
    try lagging.catchUp(1, try lagging.slot(base + 1), live_value, live, "live");
    const pinned = try lagging.pinVoterRewrite(null);
    var concurrent_wal: TestWal = .{ .allocator = a };
    defer concurrent_wal.deinit();
    var concurrent = try pinned.prepareCatchUp(a, &concurrent_wal, &cold, options);
    defer concurrent.deinit();
    try lagging.catchUp(1, next_slot, expiring_value, expiring, "expiring");
    try std.testing.expect(try pinned.finishCatchUp(&lagging, &concurrent));
    try concurrent.confirmCompactedApplication(cut);
    try std.testing.expectError(error.SnapshotRequired, concurrent.fetch(a, expiring_value));
    var staged_wal: TestWal = .{ .allocator = a };
    defer staged_wal.deinit();
    try lagging.writeCaughtUpVoter(a, &staged_wal, &cold, options);
    var recovered = try Log.recoverCompactedVoter(a, &staged_wal, lagging_config, cut, options);
    defer recovered.deinit();
    try recovered.confirmCompactedApplication(cut);
    try std.testing.expectEqual(try source.prefixHash(cut.index), try recovered.prefixHash(cut.index));
    try std.testing.expectError(error.RequestExpired, recovered.committedWindowedRequest(expiring));
    try std.testing.expectError(error.SnapshotRequired, recovered.fetch(a, expiring_value));
    try std.testing.expectEqual(Log.RequestReceipt{ .index = base + 1, .value = live_value }, (try recovered.committedWindowedRequest(live)).?);

    const members = [3]u64{ 4, 5, 6 };
    const plan: [32]u8 = @splat(37);
    const seal = try qp.membership.encodePlanned(a, 2, &members, plan);
    defer a.free(seal);
    try cold.catchUp(2, try cold.slot(last_slot.index + 1), Log.sealDigest(seal), 0, seal);
    const sealed = (try cold.handoffInfo(a)).anchor;
    var archive_wal: TestWal = .{ .allocator = a };
    defer archive_wal.deinit();
    try cold.writeCompactedArchive(a, &archive_wal, options);
    var archive = try Log.recoverCompactedArchive(a, &archive_wal, config, sealed, options);
    defer archive.deinit();

    var successor_config = config;
    successor_config.node = members[0];
    successor_config.epoch = 2;
    successor_config.members = members;
    successor_config.parent = sealed;
    var successor_wal: TestWal = .{ .allocator = a };
    defer successor_wal.deinit();
    var successor = try Log.installCompactedSuccessor(a, &successor_wal, &archive, successor_config, plan, options);
    successor.deinit();
    var reopened = try Log.recoverCompactedSuccessor(a, &successor_wal, successor_config, plan, options);
    defer reopened.deinit();
    try reopened.confirmCompactedApplication(sealed);
    try std.testing.expectEqual(sealed.hash, try reopened.prefixHash(sealed.index));
    try std.testing.expectError(error.RequestExpired, reopened.committedWindowedRequest(expiring));
    try std.testing.expectError(error.SnapshotRequired, reopened.fetch(a, expiring_value));
    try std.testing.expectEqual(Log.RequestReceipt{ .index = base + 1, .value = live_value }, (try reopened.committedWindowedRequest(live)).?);
}

test "slot-bound invocations preserve positions without retaining reusable request keys" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{
        .node = 1,
        .group = 7,
        .epoch = 1,
        .members = .{ 1, 2, 3 },
        .ordered_membership = true,
    };
    var source_wal: TestWal = .{ .allocator = a };
    defer source_wal.deinit();
    var source = try Log.create(a, &source_wal, config);
    defer source.deinit();
    const command = "apply once";
    const first = Log.slotBoundRequest(1, 71);
    const value = Log.slotBoundDigest(first, command);
    const independent = Log.slotBoundDigest(Log.slotBoundRequest(1, 72), command);
    try std.testing.expect(value != independent);
    const losing = (try source.proposeSlotBoundAfter(0, 72, command)).proposal;
    try std.testing.expectEqual(independent, losing.requested_value);
    var losing_proposal = losing.pending;
    const competing_proposal = (try source.proposeSlotBoundAfter(0, 71, command)).proposal;
    try std.testing.expectEqual(value, competing_proposal.requested_value);
    try std.testing.expectEqual(independent, competing_proposal.pending.proposal.value);
    const delayed_reply = try source.record(.{
        .slot = losing_proposal.slot,
        .step = 4,
        .proposal = .{ .value = independent, .priority = 1, .author = source.local },
    });
    const wrong = Log.slotBoundRequest(2, 71);
    try std.testing.expectError(error.WrongSlot, source.catchUp(2, try source.slot(1), Log.slotBoundDigest(wrong, command), wrong, command));
    try source.catchUp(2, try source.slot(1), value, first, command);
    try std.testing.expectEqualDeep(Log.ConditionalPayloadProposal{ .committed = 1 }, try source.proposeSlotBoundAfter(0, 71, command));
    try std.testing.expectError(error.PrefixChanged, source.proposeSlotBoundAfter(0, 72, command));
    // A durable legacy ID has an independent namespace even if its bits
    // match a scoped request. It must keep its own first-execution position.
    const legacy = Log.digest(first, command);
    try source.catchUp(2, try source.slot(2), legacy, first, command);
    try std.testing.expectEqual(@as(?u64, 2), try source.receipt(first, legacy));
    const entry = (try source.next(a, 0)).?;
    defer entry.content.deinit(a);
    try std.testing.expectEqual(.execute, entry.disposition);
    try std.testing.expectEqual(1, entry.first_index);
    try std.testing.expectEqual(1, source.indexedRequestCount());

    const options: Log.Compaction = .{ .snapshot = .{ .index = 2, .hash = try source.prefixHash(2) }, .key = @splat(49) };
    var donor_wal: TestWal = .{ .allocator = a };
    defer donor_wal.deinit();
    const cut = try source.writeCompactedVoter(a, &donor_wal, options);
    const packed_slot = donor_wal.rows.items[1];
    try std.testing.expectEqualStrings("QPJ1", packed_slot[0..4]);
    try std.testing.expectEqual(44, packed_slot.len);
    // A nonce change leaves the consensus prefix hash intact. The voter
    // cut MAC must still reject it before any receipts become visible.
    packed_slot[4] ^= 1;
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedVoter(a, &donor_wal, config, cut, options));
    packed_slot[4] ^= 1;
    var donor = try Log.recoverCompactedVoter(a, &donor_wal, config, cut, options);
    defer donor.deinit();
    try std.testing.expectError(error.SnapshotRequired, donor.completeKnownProposal(&losing_proposal));
    try donor.confirmCompactedApplication(options.snapshot);
    const compacted_lsn = donor_wal.lastLsn();
    try std.testing.expectError(error.HistoricalSlot, donor.retain(independent, Log.slotBoundRequest(1, 72), command));
    try std.testing.expectEqual(compacted_lsn, donor_wal.lastLsn());
    var in_flight = losing_proposal;
    try std.testing.expectEqualDeep(Log.Action{ .decide = value }, try donor.receive(&in_flight, config.node, delayed_reply));
    try std.testing.expectEqualDeep(Log.Action{ .decide = value }, (try donor.completeKnownProposal(&losing_proposal)).?);
    try std.testing.expectEqual(@as(?u256, value), losing_proposal.decided);
    try std.testing.expectError(error.MissingPayload, donor.fetch(a, independent));
    const transferred = try donor.compactedVoterHistoryEntry(a, 1);
    defer transferred.deinit(a);
    try std.testing.expectEqual(.slot_bound, transferred.payload.compacted);
    var replacement_config = config;
    replacement_config.node = 2;
    var original: TestWal = .{ .allocator = a };
    defer original.deinit();
    var replacement = try Log.create(a, &original, replacement_config);
    defer replacement.deinit();
    // The checkpoint also settles the recipient's uncommitted custody.
    try replacement.retain(independent, Log.slotBoundRequest(1, 72), command);
    const pending_request = Log.slotBoundRequest(3, 72);
    const pending_value = Log.slotBoundDigest(pending_request, command);
    try replacement.retain(pending_value, pending_request, command);
    var replacement_wal: TestWal = .{ .allocator = a };
    defer replacement_wal.deinit();
    try replacement.writeCaughtUpVoter(a, &replacement_wal, &donor, options);
    var recovered = try Log.recoverCompactedVoter(a, &replacement_wal, replacement_config, cut, options);
    defer recovered.deinit();
    try recovered.confirmCompactedApplication(options.snapshot);
    try std.testing.expectError(error.MissingPayload, recovered.fetch(a, independent));
    const pending_content = try recovered.fetch(a, pending_value);
    defer pending_content.deinit(a);
    try std.testing.expectEqual(pending_request, pending_content.request);
    try std.testing.expectEqual(1, recovered.indexedRequestCount());
    try std.testing.expectEqual(@as(?u64, 2), try recovered.receipt(first, legacy));
    try std.testing.expectEqual(value, (try recovered.executedCommand(1, command)).?.value);
    try std.testing.expectEqual(null, try recovered.executedCommand(1, "changed"));
    try std.testing.expectError(error.WrongSlot, recovered.catchUp(3, try recovered.slot(3), value, first, command));
    // Packed decisions cannot be used as an unauthenticated live suffix.
    _ = try replacement_wal.append(packed_slot);
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedVoter(a, &replacement_wal, replacement_config, cut, options));
}

test "compacting an ordered voter preserves receipts and unresolved recorder state" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 4, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    var source = try Log.create(a, &wal, config);
    defer source.deinit();
    const command: *const [8192]u8 = &@as([8192]u8, @splat(42));
    const pruned = Log.digest(1, command);
    const shared = Log.digest(2, "referenced by an unresolved vote");
    const suffix = Log.digest(3, "needed after snapshot");
    const retained = Log.digest(4, "later vote");
    const unbound = Log.digest(5, "held without a local vote");
    try source.catchUp(2, try source.slot(1), pruned, 1, command);
    try source.catchUp(2, try source.slot(2), shared, 2, "referenced by an unresolved vote");
    try source.catchUp(2, try source.slot(3), suffix, 3, "needed after snapshot");
    try source.retain(retained, 4, "later vote");
    try source.retain(unbound, 5, "held without a local vote");
    const pending = try source.slot(4);
    _ = try source.propose(4, shared);
    const vote: Log.Request = .{ .slot = pending, .step = 4, .proposal = .{ .value = shared, .priority = 1, .author = 0 } };
    _ = try source.record(vote);
    var advance = vote;
    advance.step = 5;
    advance.proposal.value = retained;
    const recorded = try source.record(advance);

    const Fingerprint = struct {
        fn hash(bytes: []const u8) !?Log.RequestFingerprint {
            var digest: Log.RequestFingerprint = undefined;
            std.crypto.hash.Blake3.hash(bytes, &digest, .{});
            return digest;
        }
    };
    const options: Log.Compaction = .{
        .snapshot = .{ .index = 2, .hash = try source.prefixHash(2) },
        .key = @splat(12),
        .fingerprint = Fingerprint.hash,
    };
    var compacted: TestWal = .{ .allocator = a };
    defer compacted.deinit();
    wal.reads = 0;
    const cut = try source.writeCompactedVoter(a, &compacted, options);
    // Payload copies still read their original bytes. Recorder discovery
    // and transfer skip the settled WAL prefix.
    try std.testing.expect(wal.reads < 2 * (wal.lastLsn() - 1));
    try std.testing.expectEqual(3, cut.index);
    try std.testing.expectEqual(@as(u64, 4), try source.readUpperBound());
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recover(a, &compacted, config));
    var partial: TestWal = .{ .allocator = a };
    defer partial.deinit();
    const frames = compacted.rows.items;
    const packed_receipt = frames[1];
    try std.testing.expectEqualStrings("QPJ3", packed_receipt[0..4]);
    try std.testing.expectEqual(84, packed_receipt.len);
    // Altering a request ID or fingerprint leaves the committed digest and
    // prefix unchanged. Both edits must still invalidate the voter cut.
    for ([_]usize{ 36, 52 }) |offset| {
        packed_receipt[offset] ^= 1;
        try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedVoter(a, &compacted, config, cut, options));
        packed_receipt[offset] ^= 1;
    }
    for (frames[0 .. frames.len - 1]) |frame| _ = try partial.append(frame);
    try std.testing.expectError(error.IncompleteVoterCompaction, Log.recoverCompactedVoter(a, &partial, config, cut, options));
    var missing_vote: TestWal = .{ .allocator = a };
    defer missing_vote.deinit();
    for (frames[0 .. frames.len - 2]) |frame| _ = try missing_vote.append(frame);
    _ = try missing_vote.append(frames[frames.len - 1]);
    try std.testing.expectError(error.InvalidConsensusRecord, Log.recoverCompactedVoter(a, &missing_vote, config, cut, options));

    var recovered = try Log.recoverCompactedVoter(a, &compacted, config, cut, options);
    defer recovered.deinit();
    try std.testing.expectError(error.SnapshotRequired, recovered.readUpperBound());
    try std.testing.expectError(error.SnapshotRequired, recovered.confirmCompactedApplication(.{ .index = 1, .hash = try source.prefixHash(1) }));
    try recovered.confirmCompactedApplication(options.snapshot);
    try std.testing.expectEqual(cut.hash, try recovered.prefixHash(cut.index));
    try std.testing.expectEqual(@as(u64, 4), try recovered.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 1), try recovered.receipt(1, pruned));
    try std.testing.expectEqual(try Fingerprint.hash(command), try recovered.requestFingerprint(a, pruned, Fingerprint.hash));
    try std.testing.expectError(error.SnapshotRequired, recovered.fetch(a, pruned));
    const executed = (try recovered.executedCommand(1, command)).?;
    try std.testing.expectEqual(pruned, executed.value);
    try std.testing.expectEqual(config.epoch, executed.epoch);
    try std.testing.expect((try recovered.executedCommand(1, "changed command")) == null);
    var delayed = vote;
    delayed.slot = try recovered.slot(2);
    try std.testing.expectError(error.HistoricalSlot, recovered.record(delayed));
    try std.testing.expectEqualDeep(recorded, try recovered.record(advance));
    try std.testing.expectEqualDeep(try source.store.load(pending), try recovered.store.load(pending));
    const custody = try recovered.fetch(a, unbound);
    defer custody.deinit(a);
    try std.testing.expectEqualStrings("held without a local vote", custody.bytes());
    const replay = (try recovered.next(a, options.snapshot.index)).?;
    defer replay.content.deinit(a);
    try std.testing.expectEqualStrings("needed after snapshot", replay.content.bytes());
    try recovered.learnFrom(2, pending, retained);

    var reopened = try Log.recoverCompactedVoter(a, &compacted, config, cut, options);
    defer reopened.deinit();
    try reopened.confirmCompactedApplication(options.snapshot);
    try std.testing.expectEqual(@as(?u64, 4), try reopened.receipt(4, retained));

    var next_wal: TestWal = .{ .allocator = a };
    defer next_wal.deinit();
    var updated = options;
    updated.snapshot = .{ .index = 4, .hash = try reopened.prefixHash(4) };
    const next_cut = try reopened.writeCompactedVoter(a, &next_wal, updated);
    var rewritten = try Log.recoverCompactedVoter(a, &next_wal, config, next_cut, updated);
    defer rewritten.deinit();
    try rewritten.confirmCompactedApplication(updated.snapshot);
    const boundary = (try rewritten.next(a, updated.snapshot.index - 1)).?;
    defer boundary.content.deinit(a);
    try std.testing.expectEqualStrings("later vote", boundary.content.bytes());
    try std.testing.expectEqual(@as(?u64, 1), try rewritten.receipt(1, pruned));
    try std.testing.expectEqual(@as(?u64, 4), try rewritten.receipt(4, retained));
    try std.testing.expectEqual(try Fingerprint.hash(command), try rewritten.requestFingerprint(a, pruned, Fingerprint.hash));
    try std.testing.expectEqual(try Fingerprint.hash("referenced by an unresolved vote"), try rewritten.requestFingerprint(a, shared, Fingerprint.hash));
    try std.testing.expectEqual(try Fingerprint.hash("needed after snapshot"), try rewritten.requestFingerprint(a, suffix, Fingerprint.hash));
    try std.testing.expectEqual(3, rewritten.compacted_fingerprints.items.len);
}

test "a staged voter rewrite catches up concurrent decisions and votes" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 9, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true };
    var source_wal = TestWal{ .allocator = a };
    defer source_wal.deinit();
    var source = try Log.create(a, &source_wal, config);
    defer source.deinit();
    const reused = Log.digest(1, "reuse after compaction");
    const boundary = Log.digest(2, "snapshot boundary");
    try source.catchUp(2, try source.slot(1), reused, 1, "reuse after compaction");
    try source.catchUp(2, try source.slot(2), boundary, 2, "snapshot boundary");
    const pinned = try source.pinVoterRewrite(null);
    const compaction: Log.Compaction = .{ .snapshot = pinned.cut, .key = @splat(8) };

    const late_request = Log.slotBoundRequest(2, 71);
    const late_payload = "losing proposal received after the rewrite pin";
    const late_value = Log.slotBoundDigest(late_request, late_payload);
    try source.retain(late_value, late_request, late_payload);

    // A delayed vote for the old cut needs no recorder on the new voter.
    _ = try source.record(.{ .slot = try source.slot(2), .step = 4, .proposal = .{ .value = boundary, .priority = 1, .author = 0 } });
    // No payload gets appended for this vote because the source has the
    // bytes. The staged WAL must restore them before replaying the vote.
    const repeated = try source.slot(3);
    _ = try source.propose(repeated.index, reused);
    _ = try source.record(.{ .slot = repeated, .step = 4, .proposal = .{ .value = reused, .priority = 1, .author = 0 } });
    try source.learnFrom(2, repeated, reused);

    var destination = TestWal{ .allocator = a };
    defer destination.deinit();
    var prepared = try pinned.prepare(a, &destination, compaction);
    defer prepared.deinit();
    try std.testing.expectEqual(2, prepared.log.committed);
    const packed_receipt = destination.rows.items[1];
    try std.testing.expectEqualStrings("QPJ2", packed_receipt[0..4]);
    try std.testing.expectEqual(52, packed_receipt.len);
    try std.testing.expectError(error.SnapshotRequired, prepared.log.fetch(a, reused));
    try std.testing.expectError(error.SnapshotRequired, prepared.log.readUpperBound());

    const fresh_request = Log.slotBoundRequest(4, 23);
    const fresh_command = "new slot-bound decision after staging";
    const fresh = Log.slotBoundDigest(fresh_request, fresh_command);
    try source.catchUp(2, try source.slot(4), fresh, fresh_request, fresh_command);
    const pending_value = Log.digest(4, "unresolved next slot");
    try source.retain(pending_value, 4, "unresolved next slot");
    const pending_slot = try source.slot(5);
    const vote: Log.Request = .{ .slot = pending_slot, .step = 4, .proposal = .{ .value = pending_value, .priority = 1, .author = 0 } };
    const reply = try source.record(vote);

    try prepared.finish(&source);
    try std.testing.expectError(error.SnapshotRequired, prepared.log.readUpperBound());
    try std.testing.expectEqual(source.committed, prepared.log.committed);
    try std.testing.expectError(error.ExistingReplicaLog, prepared.finish(&source));

    try prepared.log.confirmCompactedApplication(compaction.snapshot);
    source.exchangeVoterHistory(&prepared.log);
    try std.testing.expectEqual(config, source.config);
    try std.testing.expectEqual(&destination, source.store.wal);
    try std.testing.expectEqual(&source_wal, prepared.log.store.wal);
    try std.testing.expectEqual(5, try source.readUpperBound());
    try std.testing.expectEqualDeep(reply, try source.record(vote));
    try std.testing.expectEqual(@as(?u64, 1), try source.receipt(1, reused));
    try std.testing.expectEqual(fresh, (try source.executedCommand(4, fresh_command)).?.value);

    var reopened = try Log.recoverCompactedVoter(a, &destination, config, pinned.cut, compaction);
    defer reopened.deinit();
    try reopened.confirmCompactedApplication(compaction.snapshot);
    try std.testing.expectError(error.MissingPayload, reopened.fetch(a, late_value));
    try std.testing.expectEqual(5, try reopened.readUpperBound());
    try std.testing.expectEqualDeep(reply, try reopened.record(vote));
    try std.testing.expectEqual(@as(?u64, 1), try reopened.receipt(1, reused));
    try std.testing.expectEqual(fresh, (try reopened.executedCommand(4, fresh_command)).?.value);
    const concurrent = (try reopened.next(a, 3)).?;
    defer concurrent.content.deinit(a);
    try std.testing.expectEqual(fresh_request, concurrent.content.request);
    try std.testing.expectEqual(.execute, concurrent.disposition);
    const replay = (try reopened.next(a, pinned.cut.index)).?;
    defer replay.content.deinit(a);
    try std.testing.expectEqualStrings("reuse after compaction", replay.content.bytes());
    try std.testing.expectEqual(try source.prefixHash(4), try reopened.prefixHash(4));

    // Stage an already compacted source, then lose a durability barrier
    // while copying the new decision. The authoritative WAL remains usable.
    const later_pin = try reopened.pinVoterRewrite(compaction);
    var failed_wal = TestWal{ .allocator = a };
    defer failed_wal.deinit();
    var failed = try later_pin.prepare(a, &failed_wal, compaction);
    defer failed.deinit();
    try reopened.learnFrom(2, pending_slot, pending_value);
    failed_wal.fail_sync = true;
    try std.testing.expectError(error.SyncFailure, failed.finish(&reopened));
    try std.testing.expectError(error.RecoveryRequired, failed.log.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 5), try reopened.receipt(4, pending_value));
}

test "a lagging voter stages a donor snapshot with its own identity and custody" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    const config: Log.Config = .{ .node = 1, .group = 77, .epoch = 1, .members = .{ 1, 2, 3 }, .ordered_membership = true, .incarnation = @splat(9) };
    var donor_config = config;
    donor_config.node = 2;
    var recipient_wal: TestWal = .{ .allocator = a };
    defer recipient_wal.deinit();
    var donor_wal: TestWal = .{ .allocator = a };
    defer donor_wal.deinit();
    var recipient = try Log.create(a, &recipient_wal, config);
    defer recipient.deinit();
    var donor = try Log.create(a, &donor_wal, donor_config);
    defer donor.deinit();
    const shared = Log.digest(1, "both voters learned this");
    const pending = Log.digest(2, "retained only by the recipient");
    const chosen = Log.digest(3, "chosen while the recipient was offline");
    const tip_request = Log.windowedRequest(2, 4);
    const tip = Log.windowedDigest(tip_request, "last included command");
    const donor_pending = Log.digest(5, "retained only by the donor");
    try recipient.catchUp(2, try recipient.slot(1), shared, 1, "both voters learned this");
    const local_vote: Log.Request = .{ .slot = try recipient.slot(2), .step = 4, .proposal = .{ .value = pending, .priority = 1, .author = 0 } };
    _ = try recipient.recordWithContent(local_vote, .{ .value = pending, .request = 2, .bytes = "retained only by the recipient" });
    try donor.catchUp(3, try donor.slot(1), shared, 1, "both voters learned this");
    try donor.catchUp(3, try donor.slot(2), chosen, 3, "chosen while the recipient was offline");
    try donor.catchUp(3, try donor.slot(3), tip, tip_request, "last included command");
    const remote_vote: Log.Request = .{ .slot = try donor.slot(4), .step = 4, .proposal = .{ .value = donor_pending, .priority = 1, .author = 1 } };
    _ = try donor.recordWithContent(remote_vote, .{ .value = donor_pending, .request = 5, .bytes = "retained only by the donor" });
    const options: Log.Compaction = .{ .snapshot = .{ .index = 3, .hash = try donor.prefixHash(3) }, .key = @splat(12) };
    var compacted_wal: TestWal = .{ .allocator = a };
    defer compacted_wal.deinit();
    const cut = try donor.writeCompactedVoter(a, &compacted_wal, options);
    var compacted = try Log.recoverCompactedVoter(a, &compacted_wal, donor_config, cut, options);
    defer compacted.deinit();
    try compacted.confirmCompactedApplication(cut);
    try std.testing.expectError(error.SnapshotRequired, compacted.fetch(a, chosen));

    // Keep a staged image while the live recipient records another vote.
    // Verify its later prefix and carry newly retained payloads into the image.
    var live_wal: TestWal = .{ .allocator = a };
    defer live_wal.deinit();
    const pinned = try recipient.pinVoterRewrite(null);
    var live = try pinned.prepareCatchUp(a, &live_wal, &compacted, options);
    defer live.deinit();
    var fault_wal: TestWal = .{ .allocator = a };
    defer fault_wal.deinit();
    var faulted = try pinned.prepareCatchUp(a, &fault_wal, &compacted, options);
    defer faulted.deinit();
    const arrived = Log.digest(6, "custody accepted during staging");
    const lost_request = Log.slotBoundRequest(2, 8);
    const lost = Log.slotBoundDigest(lost_request, "other proposal for the covered slot");
    try recipient.retain(arrived, 6, "custody accepted during staging");
    try recipient.retain(lost, lost_request, "other proposal for the covered slot");
    _ = try recipient.recordWithContent(.{
        .slot = local_vote.slot,
        .step = local_vote.step + 1,
        .proposal = local_vote.proposal,
    }, .{ .value = pending, .request = 2, .bytes = "retained only by the recipient" });
    try std.testing.expectEqual(pinned.cut.index, recipient.committed);

    var staged: TestWal = .{ .allocator = a };
    defer staged.deinit();
    try std.testing.expectError(error.WrongSnapshotDonor, recipient.writeCaughtUpVoter(a, &staged, &recipient, options));
    try recipient.writeCaughtUpVoter(a, &staged, &compacted, options);
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverCompactedVoter(a, &staged, donor_config, cut, options));
    var recovered = try Log.recoverCompactedVoter(a, &staged, config, cut, options);
    defer recovered.deinit();
    try std.testing.expectError(error.SnapshotRequired, recovered.readUpperBound());
    try recovered.confirmCompactedApplication(cut);
    try std.testing.expectEqual(@as(u64, 3), try recovered.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 2), try recovered.receipt(3, chosen));
    try std.testing.expectEqualDeep(
        Log.RequestReceipt{ .index = 3, .value = tip },
        (try recovered.committedWindowedRequest(tip_request)).?,
    );
    try std.testing.expectError(error.HistoricalSlot, recovered.record(local_vote));
    try std.testing.expect((try recovered.recordedValue(remote_vote.slot)) == null);
    try std.testing.expectError(error.MissingPayload, recovered.fetch(a, donor_pending));
    const retained = try recovered.fetch(a, pending);
    defer retained.deinit(a);
    try std.testing.expectEqualStrings("retained only by the recipient", retained.bytes());
    _ = try recovered.recordWithContent(remote_vote, .{ .value = donor_pending, .request = 5, .bytes = "retained only by the donor" });
    try recovered.learnFrom(2, remote_vote.slot, donor_pending);
    try std.testing.expectEqual(@as(?u64, 4), try recovered.receipt(5, donor_pending));

    var broken_wal: TestWal = .{ .allocator = a };
    defer broken_wal.deinit();
    var broken = options;
    broken.snapshot.hash[0] ^= 1;
    try std.testing.expectError(error.WrongPredecessorHistory, recipient.writeCaughtUpVoter(a, &broken_wal, &compacted, broken));
    try std.testing.expectError(error.IncompleteVoterCompaction, Log.recoverCompactedVoter(a, &broken_wal, config, broken.snapshot, broken));
    try std.testing.expectEqual(@as(u64, 2), try recipient.readUpperBound());
    try std.testing.expectEqual(pending, (try recipient.recordedValue(local_vote.slot)).?);

    try recipient.catchUp(2, try recipient.slot(2), chosen, 3, "chosen while the recipient was offline");
    fault_wal.fail_sync = true;
    try std.testing.expectError(error.SyncFailure, pinned.finishCatchUp(&recipient, &faulted));
    try std.testing.expectError(error.RecoveryRequired, faulted.readUpperBound());
    try std.testing.expectEqual(@as(?u64, 2), try recipient.receipt(3, chosen));
    try std.testing.expect(try pinned.finishCatchUp(&recipient, &live));
    try std.testing.expectError(error.SnapshotRequired, live.readUpperBound());
    try live.confirmCompactedApplication(cut);
    try std.testing.expectEqual(@as(?u64, 2), try live.receipt(3, chosen));
    try std.testing.expectError(error.HistoricalSlot, live.record(local_vote));
    try std.testing.expectError(error.MissingPayload, live.fetch(a, lost));
    var reopened = try Log.recoverCompactedVoter(a, &live_wal, config, cut, options);
    defer reopened.deinit();
    try reopened.confirmCompactedApplication(cut);
    const accepted = try reopened.fetch(a, arrived);
    defer accepted.deinit(a);
    try std.testing.expectEqualStrings("custody accepted during staging", accepted.bytes());

    try recipient.catchUp(2, try recipient.slot(3), tip, tip_request, "last included command");
    try std.testing.expect(!try pinned.finishCatchUp(&recipient, &live));

    var fork_wal: TestWal = .{ .allocator = a };
    defer fork_wal.deinit();
    var fork = try Log.create(a, &fork_wal, config);
    defer fork.deinit();
    var staged_before_fork: TestWal = .{ .allocator = a };
    defer staged_before_fork.deinit();
    const fork_pin = try fork.pinVoterRewrite(null);
    var diverging = try fork_pin.prepareCatchUp(a, &staged_before_fork, &compacted, options);
    defer diverging.deinit();
    try fork.catchUp(3, try fork.slot(1), Log.digest(1, "different prefix"), 1, "different prefix");
    try std.testing.expectError(error.ConflictingDecision, fork_pin.finishCatchUp(&fork, &diverging));
    var rejected: TestWal = .{ .allocator = a };
    defer rejected.deinit();
    try std.testing.expectError(error.ConflictingDecision, fork.writeCaughtUpVoter(a, &rejected, &compacted, options));
}

test "a Raft return seals exactly its authorized slot and survives an ambiguous sync" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const cfg: Log.Config = .{ .node = 7, .group = 41, .epoch = 1, .members = .{7}, .ordered_membership = true };
    const return_plan: Log.RaftReturn = .{ .cut = 2, .plan_digest = @splat(73) };
    const encoded = try return_plan.encode(2);
    const value = Log.sealDigest(&encoded);
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        try log.retain(value, 0, &encoded);
        try std.testing.expectError(error.ParentNotSealed, log.raftReturn(a));
        try std.testing.expectEqual(@as(?u64, null), log.raftReturnCut());
        try std.testing.expectError(error.WrongSlot, log.propose(1, value));
        const slot = try log.slot(1);
        const vote: Log.Request = .{ .slot = slot, .step = 4, .proposal = .{ .value = value, .priority = 7, .author = 0 } };
        try std.testing.expectError(error.WrongSlot, log.record(vote));
        try std.testing.expectError(error.WrongSlot, log.learnFrom(7, slot, value));
        // Client bytes with ID zero remain an ordinary application command.
        const ordinary = Log.digest(0, &encoded);
        try log.retain(ordinary, 0, &encoded);
        try log.learnFrom(7, slot, ordinary);
        try std.testing.expectEqual(@as(?u64, 1), try log.receipt(0, ordinary));
        var p = try log.propose(2, value);
        var rng = std.Random.DefaultPrng.init(17);
        const reply = try log.record(try p.request(0, rng.random()));
        wal.fail_sync = true;
        try std.testing.expectError(error.SyncFailure, log.receive(&p, 7, reply));
        try std.testing.expectError(error.RecoveryRequired, log.raftReturn(a));
    }
    wal.fail_sync = false;
    var restarted = try Log.recover(a, &wal, cfg);
    defer restarted.deinit();
    try std.testing.expectEqualDeep(return_plan, try restarted.raftReturn(a));
    try std.testing.expectEqual(@as(?u64, return_plan.cut), restarted.raftReturnCut());
    try std.testing.expectEqual(@as(u64, 2), (try restarted.handoffInfo(a)).anchor.index);
    try std.testing.expectError(error.ConfigurationSealed, restarted.propose(3, value));
    try std.testing.expectError(error.UnknownVoter, restarted.authorizeHandoff(a, 73));
    var successor: TestWal = .{ .allocator = a };
    defer successor.deinit();
    try std.testing.expectError(error.WrongSuccessor, Log.installSuccessor(a, &successor, &restarted, 7, .{7}));
    try std.testing.expectEqual(@as(u64, 0), successor.lastLsn());
}

test "an ordered imported prefix survives successor installation and cold reopen" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(1, TestWal);
    const base: qp.membership.Anchor = .{ .index = 701, .hash = @splat(0x47) };
    const cfg: Log.Config = .{
        .node = 1,
        .group = 12,
        .epoch = 1,
        .members = .{1},
        .application = 41,
        .incarnation = @splat('f'),
        .ordered_membership = true,
        .snapshot_base = base,
    };
    var wal: TestWal = .{ .allocator = a };
    defer wal.deinit();
    var old = try Log.create(a, &wal, cfg);
    defer old.deinit();
    const value = Log.digest(75, "first QuePaxa write");
    try old.retain(value, 75, "first QuePaxa write");
    try std.testing.expectError(error.HistoricalSlot, old.propose(base.index, value));
    try old.learnFrom(1, try old.slot(base.index + 1), value);
    const request = Log.windowedRequest(base.index + 1, 81);
    const windowed = Log.windowedDigest(request, "before voter replacement");
    try old.catchUp(1, try old.slot(base.index + 2), windowed, request, "before voter replacement");
    const bytes = try qp.membership.encode(a, 2, &.{2});
    defer a.free(bytes);
    const seal = Log.sealDigest(bytes);
    try old.retain(seal, 0, bytes);
    try old.learnFrom(1, try old.slot(base.index + 3), seal);

    var successor_wal: TestWal = .{ .allocator = a };
    defer successor_wal.deinit();
    var successor = try Log.installSuccessor(a, &successor_wal, &old, 2, .{2});
    defer successor.deinit();
    try std.testing.expectEqual(try old.prefixHash(base.index + 3), try successor.prefixHash(base.index + 3));
    try std.testing.expectError(error.RequestAlreadyCommitted, successor.proposeWithPayload(base.index + 4, windowed, request, "before voter replacement"));
    try successor.learnFrom(2, try successor.slot(base.index + 4), value);
    var expected = successor.config;
    expected.parent = null;
    var reopened = try Log.recoverInstalled(a, &successor_wal, expected);
    defer reopened.deinit();
    try std.testing.expectEqual(base.hash, try reopened.prefixHash(base.index));
    try std.testing.expectError(error.SnapshotRequired, reopened.prefixHash(base.index - 1));
    try std.testing.expectEqual(@as(?u64, base.index + 1), try reopened.receipt(75, value));
    try std.testing.expectEqual(Log.RequestReceipt{ .index = base.index + 2, .value = windowed }, (try reopened.committedWindowedRequest(request)).?);
    try std.testing.expectEqual(try successor.prefixHash(base.index + 4), try reopened.prefixHash(base.index + 4));
    expected.snapshot_base.?.hash[0] ^= 1;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverInstalled(a, &successor_wal, expected));
    expected.snapshot_base = null;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverInstalled(a, &successor_wal, expected));
}

test "cold successor majorities preserve receipts and fence delayed votes across reused rosters" {
    try checkColdSuccessorRosters(false);
}

test "cold compacted successor majorities keep earlier receipts across repeated roster changes" {
    try checkColdSuccessorRosters(true);
}

fn checkColdSuccessorRosters(compact: bool) !void {
    try checkColdSuccessors(3, compact, &.{ .{ 1, 2, 3 }, .{ 2, 3, 4 }, .{ 5, 6, 7 }, .{ 7, 1, 8 } });
    try checkColdSuccessors(5, compact, &.{ .{ 1, 2, 3, 4, 5 }, .{ 3, 4, 5, 6, 7 }, .{ 8, 9, 10, 11, 12 }, .{ 12, 1, 8, 13, 14 } });
    try checkColdSuccessors(7, compact, &.{
        .{ 1, 2, 3, 4, 5, 6, 7 },
        .{ 4, 5, 6, 7, 8, 9, 10 },
        .{ 11, 12, 13, 14, 15, 16, 17 },
        .{ 17, 1, 11, 18, 19, 20, 21 },
    });
}

fn checkColdSuccessors(comptime voters: usize, compact: bool, rosters: []const [voters]u64) !void {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(voters, TestWal);
    const quorum = voters / 2 + 1;
    // Cross a decision page and hash anchor at the same time as a seal,
    // then reuse every roster after the boundary.
    const generations = 132;
    // Each successor installs a snapshot through its predecessor's edit
    // and replays the seal. Keep the expected cuts outside the voter WALs.
    var snapshots: [generations]Log.Compaction = undefined;
    var plans: [generations][32]u8 = undefined;
    var expected_hash: [32]u8 = @splat(0);
    var boundary_hash: [32]u8 = undefined;
    var wals: [generations][quorum]TestWal = @splat(@splat(.{ .allocator = a }));
    defer for (&wals) |*majority| {
        for (majority) |*wal| wal.deinit();
    };
    var configs: [generations][quorum]Log.Config = undefined;
    var delayed: [generations][quorum]Log.Request = undefined;
    var replies: [generations][quorum]Log.Reply = undefined;
    var rng = std.Random.DefaultPrng.init(443);
    for (0..generations) |i| {
        if (compact) rng.random().bytes(&plans[i]);
        const roster = i % rosters.len;
        const members = rosters[roster];
        // On alternate visits to a roster only its last majority is
        // available. It intersects the first in one voter and excludes
        // the preferred proposer from both the edit and the seal.
        const start = if ((i / rosters.len) % 2 == 0) 0 else voters - quorum;
        const online = members[start..][0..quorum];
        var majority: [quorum]Log = undefined;
        var opened: usize = 0;
        defer for (majority[0..opened]) |*replica| replica.deinit();
        for (&majority, 0..) |*replica, k| {
            const wal = &wals[i][k];
            replica.* = if (i == 0)
                try Log.create(a, wal, .{ .group = 19, .node = online[k], .members = members, .epoch = 1, .ordered_membership = true })
            else blk: {
                // Each successor uses a different cold donor. No live
                // proposer or spare voter participates in the transfer.
                const d = (i + k) % quorum;
                const previous = configs[i - 1][d];
                const wal_before = &wals[i - 1][d];
                var donor = if (compact and i > 1)
                    try Log.recoverCompactedSuccessor(a, wal_before, previous, plans[i - 2], snapshots[i - 2])
                else
                    try Log.recover(a, wal_before, previous);
                defer donor.deinit();
                const parent: qp.membership.Anchor = .{ .index = 2 * i, .hash = expected_hash };
                if (compact and i > 1) try donor.confirmCompactedApplication(parent);
                try std.testing.expectError(error.ConfigurationSealed, donor.propose(2 * i + 1, Log.digest(i + 1, "edit")));
                if (compact) {
                    var config = previous;
                    config.node = online[k];
                    config.members = members;
                    config.epoch = i + 1;
                    config.parent = parent;
                    var installed = try Log.installCompactedSuccessor(a, wal, &donor, config, plans[i - 1], snapshots[i - 1]);
                    errdefer installed.deinit();
                    try std.testing.expectError(error.SnapshotRequired, installed.readUpperBound());
                    try std.testing.expectError(error.SnapshotRequired, installed.confirmCompactedApplication(snapshots[i - 1].snapshot));
                    const seal = (try installed.next(a, parent.index - 1)).?;
                    defer seal.content.deinit(a);
                    try std.testing.expectEqual(.reconfigure, seal.disposition);
                    try std.testing.expectEqual(i, seal.slot.configuration);
                    try std.testing.expectEqual(parent.hash, qp.membership.extend(snapshots[i - 1].snapshot.hash, i, seal.value));
                    try installed.confirmCompactedApplication(parent);
                    try std.testing.expectEqual(parent.index, try installed.readUpperBound());
                    break :blk installed;
                }
                break :blk try Log.installSuccessor(a, wal, &donor, online[k], members);
            };
            opened += 1;
            configs[i][k] = replica.config;
            try std.testing.expectEqual(i, replica.inherited_cuts.items.len);
            for (0..i) |prior| {
                const request_id = prior + 1;
                // Every generation wrote one edit before sealing. Older edits
                // retain valid retry receipts, but crossing even one intervening
                // edit would skip work when resuming a statement timeline.
                try std.testing.expectEqual(prior + 1 == i, replica.immediatelyPrecedesHandoffs(prior + 1, 2 * prior + 1));
                // A cut itself must never stand in for the edit that preceded it.
                try std.testing.expect(!replica.immediatelyPrecedesHandoffs(prior + 1, 2 * prior + 2));
                if (compact) try std.testing.expectError(error.SnapshotRequired, replica.next(a, 2 * prior));
                try std.testing.expectEqual(@as(?u64, 2 * prior + 1), try replica.receipt(request_id, Log.digest(request_id, "edit")));
                try std.testing.expectError(error.RequestConflict, replica.receipt(request_id, Log.digest(request_id, "changed")));
            }
        }
        // Delayed frames are retained separately. Drop old donor WALs as
        // soon as this majority has installed the inherited history.
        if (i > 0) {
            for (&wals[i - 1]) |*wal| {
                wal.deinit();
                wal.* = .{ .allocator = a };
            }
        }
        for (&majority, 0..) |*replica, k| {
            const before = wals[i][k].rows.items.len;
            var prior = roster;
            while (prior < i) : (prior += rosters.len) {
                try std.testing.expectError(error.WrongSlot, replica.record(delayed[prior][k]));
            }
            try std.testing.expectEqual(before, wals[i][k].rows.items.len);
        }
        const next = &rosters[(roster + 1) % rosters.len];
        const stop = if (compact)
            try qp.membership.encodePlanned(a, i + 2, next, plans[i])
        else
            try qp.membership.encode(a, i + 2, next);
        defer a.free(stop);
        for ([_][]const u8{ "edit", stop }, 0..) |data, offset| {
            const index = 2 * i + 1 + offset;
            const request = if (offset == 0) i + 1 else 0;
            const value = if (offset == 0) Log.digest(request, data) else Log.sealDigest(data);
            for (&majority) |*replica| try replica.retain(value, request, data);
            var proposer = try majority[0].propose(index, value);
            if (offset == 0) {
                const before = wals[i][0].rows.items.len;
                var prior = roster;
                while (prior < i) : (prior += rosters.len) {
                    for (replies[prior], 0..) |reply, k| {
                        try std.testing.expectError(error.WrongSlot, majority[0].receive(&proposer, configs[prior][k].node, reply));
                    }
                }
                try std.testing.expectEqual(before, wals[i][0].rows.items.len);
            }
            const rounds: usize = if (start == 0) 1 else 3;
            for (0..rounds) |round| {
                for (&majority, 0..) |*replica, k| {
                    const vote = try proposer.request(replica.local, rng.random());
                    if (offset == 0) delayed[i][k] = vote;
                    const reply = try replica.record(vote);
                    if (offset == 0) replies[i][k] = reply;
                    const action = try majority[0].receive(&proposer, replica.config.node, reply);
                    if (k + 1 < quorum) {
                        try std.testing.expect(action == .wait);
                    } else if (round + 1 < rounds) {
                        try std.testing.expect(action == .broadcast);
                    } else try std.testing.expectEqual(value, action.decide);
                }
            }
            expected_hash = qp.membership.extend(expected_hash, i + 1, value);
            if (compact and offset == 0) snapshots[i] = .{
                .snapshot = .{ .index = index, .hash = expected_hash },
                .key = @splat(51),
            };
            if (index == 256) boundary_hash = expected_hash;
            try std.testing.expectEqual(expected_hash, majority[0].prefix_hash);
            for (majority[1..]) |*follower| {
                try follower.catchUp(online[0], try follower.slot(index), value, request, data);
                try std.testing.expectEqual(majority[0].prefix_hash, follower.prefix_hash);
            }
        }
    }
    for (0..quorum) |k| {
        const wal = &wals[generations - 1][k];
        const config = configs[generations - 1][k];
        var recovered = if (compact)
            try Log.recoverSealedCompactedSuccessor(a, wal, config, .{ .index = 2 * generations, .hash = expected_hash }, snapshots[generations - 2])
        else
            try Log.recover(a, wal, config);
        defer recovered.deinit();
        try std.testing.expectEqual(boundary_hash, try recovered.prefixHash(256));
        const proof = try recovered.pinPrefixProof(a, 2 * generations);
        defer proof.deinit(a);
        var computed = proof.base.hash;
        for (0..2 * generations) |i| {
            const position = try recovered.committedPosition(i + 1);
            computed = proof.extendAt(i + 1, computed, position.value);
            try std.testing.expectEqual(i / 2 + 1, position.epoch);
            if (i % 2 == 0) try std.testing.expectEqual(Log.digest(i / 2 + 1, "edit"), position.value);
        }
        try std.testing.expectEqual(expected_hash, computed);
        try std.testing.expectEqual(expected_hash, proof.end.hash);
    }
}

test "offline survivors preserve a hidden fast quorum despite a competing vote" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    for (0..48) |seed| {
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        var disks: [3]TestWal = @splat(.{ .allocator = a });
        defer for (&disks) |*d| d.deinit();
        var logs: [3]Log = undefined;
        var live: usize = 0;
        defer for (logs[0..live]) |*l| l.deinit();
        for (&logs, &disks, 1..) |*l, *d, node| {
            l.* = try Log.create(a, d, .{ .node = node, .members = .{ 1, 2, 3 }, .group = 7, .epoch = 1, .ordered_membership = true, .incarnation = @splat(5), .application = 9 });
            live += 1;
        }
        // The preferred proposer saw both durable replies and then lost
        // its disk without communicating the decision to either survivor.
        const chosen = Log.digest(1, "chosen");
        const witness: usize = 1 + seed % 2;
        const competing = 3 - witness;
        var fast = try logs[0].proposeWithPayload(1, chosen, 1, "chosen");
        try logs[witness].retain(chosen, 1, "chosen");
        for ([_]usize{ 0, witness }) |i| {
            const reply = try logs[i].record(try fast.request(i, random));
            _ = try fast.receive(i, reply);
        }
        try std.testing.expectEqual(chosen, fast.decided.?);
        var alt = try logs[competing].proposeWithPayload(1, Log.digest(2, "other"), 2, "other");
        _ = try logs[competing].record(try alt.request(competing, random));
        for (1..3) |i| {
            const cfg = logs[i].config;
            logs[i].deinit();
            logs[i] = try Log.recover(a, &disks[i], cfg);
        }
        const cut = try logs[competing].settleOfflinePair(a, &logs[witness], random);
        try std.testing.expectEqual(1, cut.index);
        for (logs[1..]) |*log| try std.testing.expectEqual(chosen, (try log.decision(try log.slot(1))).?);
    }
}

test "offline majority rebuild survives interrupted decisions and prefix import" {
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, TestWal);
    for (0..48) |seed| {
        var prng = std.Random.DefaultPrng.init(seed);
        const random = prng.random();
        var disks: [3]TestWal = @splat(.{ .allocator = a });
        defer for (&disks) |*d| d.deinit();
        var logs: [3]Log = undefined;
        var live: usize = 0;
        defer for (logs[0..live]) |*l| l.deinit();
        for (&logs, &disks, 1..) |*l, *d, node| {
            l.* = try Log.create(a, d, .{ .node = node, .members = .{ 1, 2, 3 }, .group = 7, .epoch = 1, .ordered_membership = true, .incarnation = @splat(5), .application = 9 });
            live += 1;
        }
        const lost = seed % 3;
        const x = &logs[(lost + 1) % 3];
        const y = &logs[(lost + 2) % 3];
        for (1..5) |i| {
            const value = Log.digest(i, "committed");
            try x.catchUp(y.config.node, try x.slot(i), value, i, "committed");
            if (i <= seed % 5) try y.catchUp(x.config.node, try y.slot(i), value, i, "committed");
        }
        const next = Log.digest(5, "unannounced");
        try x.retain(next, 5, "unannounced");
        var p = try x.propose(5, next);
        _ = try x.record(try p.request(x.local, random));
        const anchor = try x.settleOfflinePair(a, y, random);
        try std.testing.expectEqual(5, anchor.index);
        try std.testing.expectEqualDeep(anchor, try y.settleOfflinePair(a, x, random));
        try std.testing.expectError(error.InvalidConfiguration, x.settleOfflinePair(a, x, random));
        const fresh = &logs[lost];
        try fresh.copyDecisions(a, x, random.intRangeAtMost(u64, 0, anchor.index));
        const cfg = fresh.config;
        fresh.deinit();
        fresh.* = try Log.recover(a, &disks[lost], cfg);
        try fresh.copyDecisions(a, y, anchor.index);
        try std.testing.expectEqualDeep(anchor.hash, fresh.prefix_hash);
        try std.testing.expectEqual(@as(?u64, 5), try fresh.receipt(5, next));
        fresh.config.incarnation = @splat(8);
        try std.testing.expectError(error.ReplicaManifestMismatch, fresh.copyDecisions(a, x, 5));
    }
}
