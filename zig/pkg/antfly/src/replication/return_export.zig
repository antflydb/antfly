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

//! Capture the provisional image and receipts for a return to Raft.
const std = @import("std");
const checkpoint_storage = @import("replication_checkpoint");
const handoff = @import("handoff.zig");
const request_identity = @import("request_identity.zig");
const return_image = @import("return_image.zig");

pub const Destination = struct {
    migration: u128,
    group: u64,
    incarnation: [32]u8,
    voters: []const u64,
    image_source: ?u64 = null,
    identified_rows: bool = false,

    pub fn fromPlan(plan: handoff.ReturnPlan) Destination {
        return .{
            .migration = plan.migration,
            .group = plan.target_group,
            .incarnation = plan.target_incarnation,
            .voters = plan.target_voters,
            .image_source = plan.image_source,
            .identified_rows = plan.identified_rows,
        };
    }
};

pub const Limits = struct {
    entries: u64,
    snapshot_bytes: usize,
};

/// The controller must authorize this plan and commit the terminal decision
/// before collecting independent voter attestations.
pub const Draft = struct {
    arena: std.heap.ArenaAllocator,
    plan: handoff.ReturnPlan,
    snapshot: []const u8 = &.{},
    application_manifest: []const u8 = &.{},
    receipts: []const handoff.ReplayReceipt,

    pub fn image(self: *const Draft) return_image.Image {
        return .{ .bytes = self.snapshot, .manifest = self.application_manifest };
    }

    pub fn deinit(self: *Draft) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub const Capture = struct {
    draft: Draft,
    source: checkpoint_storage.Pin,

    /// Consume the capture. Materialize the immutable snapshot outside the
    /// peer's apply lock. A later command invalidates the plan at seal time.
    pub fn materialize(self: Capture, snapshot_limit: usize) !Draft {
        return self.materializeForSource(snapshot_limit, null);
    }

    pub fn materializeForSource(self: Capture, snapshot_limit: usize, producer_key: ?[32]u8) !Draft {
        var draft = self.draft;
        errdefer draft.deinit();
        defer self.source.deinit();
        if (draft.plan.protected_native != (producer_key != null)) return error.InvalidHandoffPlan;
        const alloc = draft.arena.allocator();
        var image = try self.source.materialize(alloc);
        defer image.deinit(alloc);
        if (image.len() == 0) return error.HandoffSnapshotUnavailable;
        if (image.len() > snapshot_limit) return error.HandoffSnapshotTooLarge;
        switch (image) {
            .bytes => |bytes| {
                draft.snapshot = bytes;
                image = .{ .bytes = &.{} };
            },
            .artifact => |artifact| {
                const manifest = artifact.applicationManifest();
                if (manifest.len > return_image.max_manifest_bytes or manifest.len > snapshot_limit - artifact.len())
                    return error.HandoffSnapshotTooLarge;
                draft.application_manifest = try alloc.dupe(u8, manifest);
                draft.snapshot = try artifact.readAll(alloc);
                if (draft.snapshot.len != artifact.len()) return error.ConflictingHandoff;
            },
        }
        try draft.plan.requireImageClass(draft.image());
        draft.plan.snapshot_sha256 = try draft.image().digest();
        // The only input to this pin is the owner's immutable local capture.
        // The caller can retain the authenticated plan through a restart
        // without leaving another image or a growing list of markers behind.
        if (producer_key) |key| draft.plan.capture_pin = try draft.plan.captureAuthenticator(key);
        return draft;
    }
};

/// Caller holds the log and application serialization lock.
pub fn pin(alloc: std.mem.Allocator, log: anytype, application: anytype, destination: Destination, entry_limit: u64) !Capture {
    if (log.sealed != null) return error.ConfigurationSealed;
    var draft = try localHistory(alloc, log, application, destination, log.committed, entry_limit);
    errdefer draft.deinit();
    const source = try application.prepareReturnSource(draft.plan.source_group, log.committed, draft.plan.protected_native);
    return .{ .draft = draft, .source = source };
}

/// Recheck the producer's authenticated capture against the current persisted
/// source, including after a restart or a lost acknowledgement of the seal.
/// The caller holds the peer mutex. No second materialization is permitted.
pub fn verifyPinned(alloc: std.mem.Allocator, log: anytype, application: anytype, plan: handoff.ReturnPlan, key: [32]u8, entry_limit: u64) !void {
    try plan.requireCapture(key);
    const digest = try plan.digest();
    const index = plan.cut - 1;
    if (log.sealed == null) {
        if (log.committed != index) return error.PrefixChanged;
    } else {
        const terminal = try log.raftReturn(alloc);
        if (terminal.cut != plan.cut or !std.mem.eql(u8, &terminal.plan_digest, &digest)) return error.WrongSuccessor;
    }
    var draft = try localHistory(alloc, log, application, .fromPlan(plan), index, entry_limit);
    defer draft.deinit();
    if (!draft.plan.protected_native) return error.WrongHandoffApplication;
    draft.plan.snapshot_sha256 = plan.snapshot_sha256;
    draft.plan.capture_pin = plan.capture_pin;
    if (!std.mem.eql(u8, &try draft.plan.digest(), &digest)) return error.ConflictingHandoff;
}

fn localHistory(alloc: std.mem.Allocator, log: anytype, application: anytype, destination: Destination, index: u64, entry_limit: u64) !Draft {
    if (!log.config.ordered_membership) return error.FixedConfiguration;
    const incarnation = log.config.incarnation orelse return error.ConflictingHandoff;
    if (destination.image_source) |source| {
        if (source != log.config.node) return error.InvalidHandoffPlan;
    }
    const group = log.config.group;
    const prefix = try log.prefixHash(index);
    const applied = try application.raftReturnAppliedCut(group, log.config.application);
    if (applied.index != index or !std.mem.eql(u8, &applied.hash, &prefix)) return error.ConflictingHandoff;
    var offset: u64 = if (log.config.snapshot_base) |base| base.index else 0;
    if (index < offset) return error.IncompleteHandoff;
    if (index - offset > entry_limit) return error.HandoffEntryLimitExceeded;
    var plan: handoff.ReturnPlan = .{
        .migration = destination.migration,
        .source_group = group,
        .source_epoch = log.config.epoch,
        .source_application = log.config.application,
        .source_incarnation = incarnation,
        .cut = try std.math.add(u64, index, 1),
        .prefix_hash = prefix,
        .target_group = destination.group,
        .target_incarnation = destination.incarnation,
        .source_voters = &log.config.members,
        .target_voters = destination.voters,
        .image_source = destination.image_source,
        .identified_rows = destination.identified_rows,
        .protected_native = try application.raftReturnProtected(),
        .snapshot_sha256 = @splat(0),
        .receipts_sha256 = @splat(0),
    };
    try plan.validateDraft();
    if (plan.protected_native and index - offset > handoff.max_protected_receipts)
        return error.HandoffEntryLimitExceeded;

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    plan.source_voters = try owned.dupe(u64, plan.source_voters);
    plan.target_voters = try owned.dupe(u64, plan.target_voters);
    var rows: std.ArrayList(handoff.ReplayReceipt) = .empty;
    var hash = try log.prefixHash(offset);
    while (offset < index) {
        const entry = (try log.next(alloc, offset)) orelse return error.IncompleteHandoff;
        defer entry.content.deinit(alloc);
        if (entry.slot.index <= offset or entry.slot.index > index) return error.IncompleteHandoff;
        offset = entry.slot.index;
        hash = entry.extendPrefix(hash);
        if (entry.disposition != .execute) continue;
        const outcome = try application.raftReturnOutcome(group, offset, entry.value, hash);
        try rows.append(owned, .{
            .index = offset,
            .request = entry.content.request,
            .value = entry.value,
            .outcome = try owned.dupe(u8, &outcome),
            .request_digest = try request_identity.fromAdmitted(entry.content.bytes()),
        });
    }
    if (!std.mem.eql(u8, &hash, &prefix)) return error.ConflictingHandoff;
    plan.receipts_sha256 = try plan.receiptHash(rows.items);
    return .{ .arena = arena, .plan = plan, .receipts = rows.items };
}

test "QuePaxa protected native return pins the exact capture across restart and seal retries" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const qp = @import("quepaxa");
    const raft = @import("raft_engine");
    const local = @import("antfly_local_sources");
    const Log = qp.ReplicaLog(3, qp.testing.MemoryWal);
    const Cursor = @import("../quepaxa/checkpoint.zig").CheckpointedApply;
    const Machine = raft.runtime.storage_iface.StateMachine;
    const Authority = @import("../data/storage/managed_apply_snapshot.zig").Authority;
    const Fixture = struct {
        dir: std.Io.Dir,
        authority: Authority,
        protected: bool = true,
        prepared: usize = 0,
        const private_row = "AFDS\x04native return private row";

        fn transfer(ptr: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.protected;
        }

        fn prepare(ptr: *anyopaque, group: u64, index: u64) !?checkpoint_storage.Pin {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (group != 41 or index != 1 or self.prepared != 0) return error.UnexpectedRecapture;
            self.prepared += 1;
            return .{ .ptr = ptr, .vtable = &.{ .materialize = materialize, .deinit = release } };
        }

        fn materialize(ptr: *anyopaque, alloc: std.mem.Allocator) !checkpoint_storage.Materialization {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const fixture_io = std.testing.io;
            var ciphertext: std.Io.Writer.Allocating = .init(alloc);
            defer ciphertext.deinit();
            var sealed = try self.authority.start(alloc, fixture_io, 41, 1, &ciphertext.writer);
            defer sealed.stream.deinit(alloc);
            try sealed.stream.interface.writeAll(private_row);
            try sealed.stream.finish();
            const witness = try self.authority.sealWitness(alloc, fixture_io, 41, 1, sealed.materialization, "private witness");
            defer alloc.free(witness);
            try self.dir.writeFile(fixture_io, .{ .sub_path = "return.afe", .data = ciphertext.written() });
            const path = try self.dir.realPathFileAlloc(fixture_io, "return.afe", alloc);
            defer alloc.free(path);
            const Artifact = @import("file_snapshot_artifact.zig").FileSnapshotArtifact;
            return .{ .artifact = try Artifact.createWithApplicationManifest(alloc, fixture_io, path, ciphertext.written().len, witness) };
        }

        fn release(_: *anyopaque) void {}
        fn apply(_: *anyopaque, _: Machine, _: u64, _: raft.core.Entry) !Cursor.Observation {
            return .{};
        }
        fn rejection(_: []const u8) anyerror {
            return error.UnsupportedApplicationResult;
        }
        fn unused(_: *anyopaque, _: u64, _: ?raft.core.types.Snapshot, _: []const raft.core.Entry, _: []const raft.core.ReadState) !void {
            unreachable;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "keys.json", .data =
        \\{"active":"k","keys":[{"id":"k","key":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"}]}
    });
    const ring_path = try tmp.dir.realPathFileAlloc(io, "keys.json", a);
    defer a.free(ring_path);
    var ring: local.common_secret_keyring.Keyring = .{ .alloc = a, .io = io, .path = ring_path };
    var fixture: Fixture = .{ .dir = tmp.dir, .authority = .{ .scope = @splat(32), .provider = ring.provider() } };
    const machine: Machine = .{ .ptr = &fixture, .vtable = &.{ .prepare_snapshot = Fixture.prepare, .apply_ready = Fixture.unused } };
    const observer: Cursor.Observer = .{
        .ptr = &fixture,
        .native_policy = .require_protected,
        .native_return_protected = Fixture.transfer,
        .apply = Fixture.apply,
        .rejection = Fixture.rejection,
    };
    const cfg: Log.Config = .{
        .node = 3,
        .group = 41,
        .epoch = 1,
        .application = 5,
        .incarnation = "11111111111111111111111111111111".*,
        .members = .{ 3, 1, 2 },
        .ordered_membership = true,
    };
    const destination: Destination = .{
        .migration = 71,
        .group = cfg.group,
        .incarnation = "22222222222222222222222222222222".*,
        .voters = &.{ 4, 5, 6 },
        .image_source = cfg.node,
        .identified_rows = true,
    };
    const root: [32]u8 = @splat(12);
    const key = handoff.voterKey(root, cfg.group, cfg.node);
    const command = try request_identity.addToBatch(a, @splat(8), "{\"table\":\"docs\"}");
    defer a.free(command);
    const value = Log.digest(5, command);
    var wal: qp.testing.MemoryWal = .{ .allocator = a };
    defer wal.deinit();
    var draft = blk: {
        var log = try Log.create(a, &wal, cfg);
        defer log.deinit();
        var cursor = try Cursor.openWithResults(io, tmp.dir, &log, machine, .create, observer);
        defer cursor.deinit();
        try log.retain(value, 5, command);
        try log.learnFrom(3, try log.slot(1), value);
        const entry = (try log.next(a, 0)).?;
        defer entry.content.deinit(a);
        try cursor.applyEntry(entry);
        // The mismatched owner must be rejected before even preparing a file.
        fixture.protected = false;
        try std.testing.expectError(error.InvalidApplicationSnapshot, pin(a, &log, &cursor, destination, 1));
        fixture.protected = true;
        try std.testing.expectError(error.InvalidApplicationSnapshot, cursor.prepareRaftReturnSnapshot(41, 1));
        cursor.results.?.observer.native_return_protected = null;
        try std.testing.expectError(error.InvalidApplicationSnapshot, pin(a, &log, &cursor, destination, 1));
        cursor.results.?.observer.native_return_protected = Fixture.transfer;
        var unidentified = destination;
        unidentified.identified_rows = false;
        try std.testing.expectError(error.InvalidHandoffPlan, pin(a, &log, &cursor, unidentified, 1));
        try std.testing.expectEqual(0, fixture.prepared);
        const capture = try pin(a, &log, &cursor, destination, 1);
        break :blk try capture.materializeForSource(1 << 20, key);
    };
    defer draft.deinit();
    try std.testing.expectError(error.FileNotFound, tmp.dir.access(io, "return.afe", .{}));
    try std.testing.expect(std.mem.indexOf(u8, draft.snapshot, Fixture.private_row) == null);
    try std.testing.expect(std.mem.indexOf(u8, draft.application_manifest, "private witness") == null);
    try std.testing.expect(draft.plan.protected_native and draft.plan.capture_pin != null);
    try std.testing.expectEqual(try handoff.protectedReceiptHash(draft.receipts, draft.plan.cut), draft.plan.receipts_sha256);
    const encoded = try std.json.Stringify.valueAlloc(a, draft.plan, .{});
    defer a.free(encoded);
    const restored = try std.json.parseFromSlice(handoff.ReturnPlan, a, encoded, .{});
    defer restored.deinit();
    const plan = restored.value;
    const auth: handoff.Authorization = .{ .plan_digest = try draft.plan.digest(), .verification_root = root };
    try std.testing.expectEqual(auth.plan_digest, try plan.digest());
    const terminal = try (Log.RaftReturn{ .cut = plan.cut, .plan_digest = auth.plan_digest }).encode(cfg.epoch + 1);
    const seal = Log.sealDigest(&terminal);
    {
        var log = try Log.recover(a, &wal, cfg);
        defer log.deinit();
        var cursor = try Cursor.openWithResults(io, tmp.dir, &log, machine, .recover, observer);
        defer cursor.deinit();
        try verifyPinned(a, &log, &cursor, plan, key, 1);
        try std.testing.expectError(error.HandoffEntryLimitExceeded, verifyPinned(a, &log, &cursor, plan, key, 0));
        var crossed = plan;
        crossed.target_voters = &.{ 4, 5, 7 };
        try std.testing.expectError(error.InvalidHandoffReceipt, verifyPinned(a, &log, &cursor, crossed, key, 1));
        crossed = plan;
        crossed.receipts_sha256[0] ^= 1;
        crossed.capture_pin = try crossed.captureAuthenticator(key);
        try std.testing.expectError(error.ConflictingHandoff, verifyPinned(a, &log, &cursor, crossed, key, 1));
        // Even a valid capture pin cannot authorize a clear-history digest
        // for a protected image before the source commits its terminal seal.
        crossed = plan;
        crossed.receipts_sha256 = try handoff.replayReceiptHash(draft.receipts, plan.cut);
        crossed.capture_pin = try crossed.captureAuthenticator(key);
        try std.testing.expectError(error.ConflictingHandoff, verifyPinned(a, &log, &cursor, crossed, key, 1));
        try std.testing.expectError(error.ConflictingHandoff, crossed.verifyImage(.{
            .plan_digest = try crossed.digest(),
            .verification_root = root,
        }, &.{}, draft.image(), draft.receipts));
        try log.retain(seal, 0, &terminal);
        try log.learnFrom(3, try log.slot(2), seal);
    }
    var log = try Log.recover(a, &wal, cfg);
    defer log.deinit();
    var cursor = try Cursor.openWithResults(io, tmp.dir, &log, machine, .recover, observer);
    defer cursor.deinit();
    try verifyPinned(a, &log, &cursor, plan, key, 1);
    // A preexisting clear proof is never authority for a protected capture.
    try cursor.recordVerifiedRaftReturnImage(auth.plan_digest);
    const wrong_key = handoff.voterKey(root, cfg.group, 1);
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.attestApprovedImage(a, &log, &cursor, draft.receipts, wrong_key));
    fixture.protected = false;
    cursor.results.?.observer.native_policy = .allow_native;
    try std.testing.expectError(error.WrongHandoffApplication, plan.attestApprovedImage(a, &log, &cursor, draft.receipts, key));
    cursor.results.?.observer.native_policy = .require_protected;
    fixture.protected = true;
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.attestWitness(a, &log, &cursor, draft.receipts, key));
    const producer = try plan.attestApprovedImage(a, &log, &cursor, draft.receipts, key);
    try std.testing.expectError(error.IncompleteHandoff, plan.verifyImage(auth, &.{producer}, draft.image(), draft.receipts));
    var witnesses: [2]handoff.Receipt = undefined;
    for (cfg.members[1..], &witnesses) |node, *receipt| {
        var other_cfg = cfg;
        other_cfg.node = node;
        var witness_wal: qp.testing.MemoryWal = .{ .allocator = a };
        defer witness_wal.deinit();
        var witness_log = try Log.create(a, &witness_wal, other_cfg);
        defer witness_log.deinit();
        var other = std.testing.tmpDir(.{});
        defer other.cleanup();
        var witness = try Cursor.openWithResults(io, other.dir, &witness_log, machine, .create, observer);
        defer witness.deinit();
        try witness_log.retain(value, 5, command);
        try witness_log.learnFrom(3, try witness_log.slot(1), value);
        const first = (try witness_log.next(a, 0)).?;
        defer first.content.deinit(a);
        try witness.applyEntry(first);
        try witness_log.retain(seal, 0, &terminal);
        try witness_log.learnFrom(3, try witness_log.slot(2), seal);
        const witness_key = handoff.voterKey(root, cfg.group, node);
        try std.testing.expectError(error.MissingImageSourceAttestation, plan.attestApprovedImage(a, &witness_log, &witness, draft.receipts, witness_key));
        receipt.* = try plan.attestWitness(a, &witness_log, &witness, draft.receipts, witness_key);
    }
    try std.testing.expectError(error.MissingImageSourceAttestation, plan.verifyImage(auth, &witnesses, draft.image(), draft.receipts));
    const quorum = [_]handoff.Receipt{ producer, witnesses[0] };
    try plan.verifyImage(auth, &quorum, draft.image(), draft.receipts);
    try std.testing.expectEqual(1, fixture.prepared);
    try std.testing.expectError(error.WrongHandoffApplication, plan.verifyImage(auth, &quorum, .{ .bytes = Fixture.private_row }, draft.receipts));
    try std.testing.expectError(error.WrongHandoffApplication, plan.verifyImage(auth, &quorum, .{ .bytes = draft.snapshot }, draft.receipts));
    const crossed_manifest = try fixture.authority.sealWitness(a, io, cfg.group, 1, @splat(6), "a different materialization");
    defer a.free(crossed_manifest);
    try std.testing.expectError(error.ConflictingHandoff, plan.verifyImage(auth, &quorum, .{ .bytes = draft.snapshot, .manifest = crossed_manifest }, draft.receipts));
    var downgrade = plan;
    downgrade.protected_native = false;
    downgrade.capture_pin = null;
    try std.testing.expectError(error.WrongHandoffApplication, downgrade.verifyImage(auth, &quorum, draft.image(), draft.receipts));
    const swapped = try a.dupe(u8, draft.snapshot);
    defer a.free(swapped);
    swapped[swapped.len - 1] ^= 1;
    try std.testing.expectError(error.ConflictingHandoff, plan.verifyImage(auth, &quorum, .{ .bytes = swapped, .manifest = draft.application_manifest }, draft.receipts));
    var forged = plan;
    forged.capture_pin = try forged.captureAuthenticator(wrong_key);
    const forged_auth: handoff.Authorization = .{ .verification_root = root, .plan_digest = try forged.digest() };
    try std.testing.expectError(error.InvalidHandoffReceipt, forged.verifyImage(forged_auth, &quorum, draft.image(), draft.receipts));
}
