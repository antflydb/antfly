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
    try log.catchUp(8, first, value, 9, command);
    try log.catchUp(8, try log.slot(2), value, 9, command);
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
    try std.testing.expectError(error.LostApplyAcknowledgment, log.applyOne(a, &sink));
    try std.testing.expect(try log.applyOne(a, &sink));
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

test "competing proposers agree after reordered traffic and repeated cold restarts" {
    const Core = qp.Slot(u64, 3);
    const Replica = qp.WalStore(u64, 3, TestWal);
    const Delivery = union(enum) {
        request: struct { from: u8, to: u8, value: Core.Request },
        reply: struct { from: u8, to: u8, value: Core.Reply },
    };
    const Transport = struct {
        fn broadcast(pending: *std.ArrayListUnmanaged(Delivery), proposer: *Core.Proposer, node: u8, random: std.Random) !void {
            for (0..3) |index| {
                const to: u8 = @intCast(index);
                const request = try proposer.request(to, random);
                try pending.append(std.testing.allocator, .{ .request = .{ .from = node, .to = to, .value = request } });
            }
        }
    };
    const a = std.testing.allocator;
    var latest_step: u64 = 0;
    var histories_with_a_decision: usize = 0;

    for (0..96) |seed| {
        errdefer std.debug.print("QuePaxa reordered restart schedule seed={d}\n", .{seed});
        var draws = std.Random.DefaultPrng.init(seed);
        const random = draws.random();
        var wals: [3]TestWal = @splat(.{ .allocator = a });
        defer for (&wals) |*wal| wal.deinit();
        var replicas: [3]Replica = undefined;
        var opened: usize = 0;
        defer for (replicas[0..opened]) |*replica| replica.deinit();
        var proposers: [3]Core.Proposer = undefined;
        var pending: std.ArrayListUnmanaged(Delivery) = .empty;
        defer pending.deinit(a);
        for (&replicas, &wals, &proposers, 0..) |*replica, *wal, *proposer, node| {
            replica.* = try Replica.open(a, wal, node + 1);
            opened += 1;
            proposer.* = try Core.Proposer.init(id, @intCast(node), node + 1, replica);
            try Transport.broadcast(&pending, proposer, @intCast(node), random);
        }
        var chosen: ?u64 = null;

        for (0..1200) |tick| {
            const node = random.uintLessThan(u8, replicas.len);
            switch (random.uintLessThan(u8, 32)) {
                0 => {
                    const reopened = try Replica.open(a, &wals[node], @as(u64, node) + 1);
                    replicas[node].deinit();
                    replicas[node] = reopened;
                    proposers[node] = try Core.Proposer.init(id, node, tick + 4, &replicas[node]);
                    // Requests and replies already in flight survive the restart.
                    try Transport.broadcast(&pending, &proposers[node], node, random);
                },
                1...2 => {
                    const proposer = &proposers[node];
                    if (proposer.decided != null) continue;
                    try Transport.broadcast(&pending, proposer, node, random);
                },
                3...30 => {
                    if (pending.items.len == 0) continue;
                    switch (pending.swapRemove(random.uintLessThan(usize, pending.items.len))) {
                        .request => |delivery| {
                            const reply = try Core.Recorder.record(id, delivery.value, &replicas[delivery.to]);
                            latest_step = @max(latest_step, reply.step);
                            try pending.append(a, .{ .reply = .{ .from = delivery.to, .to = delivery.from, .value = reply } });
                        },
                        .reply => |delivery| switch (try proposers[delivery.to].receive(delivery.from, delivery.value)) {
                            .decide => |value| {
                                try std.testing.expectEqual(chosen orelse value, value);
                                chosen = value;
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

        // Stop the competing proposers and discard their undelivered traffic.
        // A cold surviving majority must recover the prior decision, if any.
        const missing = seed % replicas.len;
        const first = (missing + 1) % replicas.len;
        const second = (missing + 2) % replicas.len;
        for ([_]usize{ first, second }) |voter| {
            const reopened = try Replica.open(a, &wals[voter], voter + 1);
            replicas[voter].deinit();
            replicas[voter] = reopened;
        }
        var recovery = try Core.Proposer.init(id, @intCast(first), 2000, &replicas[first]);
        for (0..64) |_| {
            const request = try recovery.request(first, random);
            const reply = try Core.Recorder.record(id, request, &replicas[first]);
            try std.testing.expectEqual(.wait, try recovery.receive(first, reply));
            const other_request = try recovery.request(second, random);
            const other_reply = try Core.Recorder.record(id, other_request, &replicas[second]);
            switch (try recovery.receive(second, other_reply)) {
                .decide => |value| {
                    try std.testing.expectEqual(chosen orelse value, value);
                    break;
                },
                .broadcast => {},
                .wait => return error.MajorityDidNotRespond,
            }
        } else return error.MajorityDidNotDecide;
    }
    try std.testing.expect(histories_with_a_decision > 0);
    try std.testing.expect(latest_step >= 12);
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
    var old = try Log.create(a, &old_wal, cfg);
    defer old.deinit();
    const value = Log.digest(1, "command");
    try old.retain(value, 1, "command");
    for (1..260) |i| try old.learnFrom(1, try old.slot(i), value);
    const bytes = try qp.membership.encode(a, 2, &.{2});
    defer a.free(bytes);
    const seal = Log.sealDigest(bytes);
    try old.retain(seal, 0, bytes);
    try old.learnFrom(1, try old.slot(260), seal);

    var successor_wal = TestWal{ .allocator = a };
    defer successor_wal.deinit();
    var installed = try Log.installSuccessor(a, &successor_wal, &old, 2, .{2});
    defer installed.deinit();
    for (261..517) |i| try installed.learnFrom(2, try installed.slot(i), value);
    var reopened = try Log.recover(a, &successor_wal, installed.config);
    defer reopened.deinit();
    var hash: [32]u8 = @splat(0);
    for (1..517) |i| {
        hash = qp.membership.extend(hash, if (i <= 260) 1 else 2, if (i == 260) seal else value);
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
    const bytes = try qp.membership.encode(a, 2, &.{2});
    defer a.free(bytes);
    const seal = Log.sealDigest(bytes);
    try old.retain(seal, 0, bytes);
    try old.learnFrom(1, try old.slot(base.index + 2), seal);

    var successor_wal: TestWal = .{ .allocator = a };
    defer successor_wal.deinit();
    var successor = try Log.installSuccessor(a, &successor_wal, &old, 2, .{2});
    defer successor.deinit();
    try std.testing.expectEqual(try old.prefixHash(base.index + 2), try successor.prefixHash(base.index + 2));
    try successor.learnFrom(2, try successor.slot(base.index + 3), value);
    var expected = successor.config;
    expected.parent = null;
    var reopened = try Log.recoverInstalled(a, &successor_wal, expected);
    defer reopened.deinit();
    try std.testing.expectEqual(base.hash, try reopened.prefixHash(base.index));
    try std.testing.expectError(error.SnapshotRequired, reopened.prefixHash(base.index - 1));
    try std.testing.expectEqual(@as(?u64, base.index + 1), try reopened.receipt(75, value));
    try std.testing.expectEqual(try successor.prefixHash(base.index + 3), try reopened.prefixHash(base.index + 3));
    expected.snapshot_base.?.hash[0] ^= 1;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverInstalled(a, &successor_wal, expected));
    expected.snapshot_base = null;
    try std.testing.expectError(error.ReplicaManifestMismatch, Log.recoverInstalled(a, &successor_wal, expected));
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
