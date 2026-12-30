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

//! Identity of a cold Raft-to-QuePaxa handoff. The host pins the source
//! incarnation and application snapshot and authenticates receipt provenance.
const std = @import("std");
const request_envelope = @import("request_envelope.zig");
const return_image = @import("return_image.zig");
const Mac = std.crypto.auth.hmac.sha2.HmacSha256;

/// The control plane provisions the derived key to its source storage
/// owner. The receiver verifies receipts using a separately provisioned root.
pub fn voterKey(root: [32]u8, group: u64, node: u64) [32]u8 {
    var mac = Mac.init(&root);
    mac.update("Antfly cold handoff source voter key v1");
    var id: [16]u8 = undefined;
    std.mem.writeInt(u64, id[0..8], group, .little);
    std.mem.writeInt(u64, id[8..16], node, .little);
    mac.update(&id);
    return mac.finalResult();
}

pub const NativeSource = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    table_name: []const u8,
    image_source: u64,

    pub fn eql(self: NativeSource, other: NativeSource) bool {
        return self.metadata_group == other.metadata_group and self.table_id == other.table_id and
            self.image_source == other.image_source and
            std.mem.eql(u8, &self.metadata_incarnation, &other.metadata_incarnation) and
            std.mem.eql(u8, self.table_name, other.table_name);
    }
};

pub const Plan = struct {
    migration: u128,
    group: u64,
    term: u64,
    index: u64,
    application: u64,
    snapshot_sha256: [32]u8,
    // Raft voter sets are canonicalized by the caller in increasing order.
    source_voters: []const u64,
    // QuePaxa uses this order to select the preferred proposer.
    target_voters: []const u64,
    native: ?NativeSource = null,

    pub const max_native_image_bytes = 32 * 1024 * 1024;

    fn validate(self: Plan) !void {
        if (self.migration == 0 or self.group == 0 or self.term == 0 or self.index == 0 or self.index == std.math.maxInt(u64) or self.application == 0)
            return error.InvalidHandoffPlan;
        if (self.source_voters.len == 0 or self.source_voters.len > 255 or
            self.target_voters.len == 0 or self.target_voters.len > 255) return error.InvalidHandoffPlan;
        var previous: u64 = 0;
        for (self.source_voters) |voter| {
            if (voter <= previous) return error.InvalidHandoffPlan;
            previous = voter;
        }
        for (self.target_voters, 0..) |voter, i| {
            if (voter == 0 or std.mem.indexOfScalar(u64, self.target_voters[0..i], voter) != null)
                return error.InvalidHandoffPlan;
        }
        if (self.native) |native| {
            if (native.metadata_group == 0 or !validIncarnation(native.metadata_incarnation) or native.table_id == 0 or
                native.table_name.len == 0 or native.table_name.len > 4096 or
                std.mem.indexOfScalar(u64, self.source_voters, native.image_source) == null)
                return error.InvalidHandoffPlan;
            for (self.target_voters) |voter| {
                if (std.mem.indexOfScalar(u64, self.source_voters, voter) != null) return error.InvalidHandoffPlan;
            }
        }
    }

    pub fn digest(self: Plan) ![32]u8 {
        try self.validate();
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(if (self.native != null) "Antfly Raft to QuePaxa native cold handoff v1" else "Antfly Raft to QuePaxa cold handoff v1");
        var id: [16]u8 = undefined;
        std.mem.writeInt(u128, &id, self.migration, .little);
        hash.update(&id);
        var field: [8]u8 = undefined;
        for ([_]u64{ self.group, self.term, self.index, self.application }) |number| {
            std.mem.writeInt(u64, &field, number, .little);
            hash.update(&field);
        }
        hash.update(&self.snapshot_sha256);
        if (self.native) |native| {
            hashInt(&hash, native.metadata_group);
            hash.update(&native.metadata_incarnation);
            hashInt(&hash, native.table_id);
            hashInt(&hash, @as(u64, @intCast(native.table_name.len)));
            hash.update(native.table_name);
            hashInt(&hash, native.image_source);
        }
        for ([_][]const u64{ self.source_voters, self.target_voters }) |members| {
            hash.update(&.{@intCast(members.len)});
            for (members) |member| {
                std.mem.writeInt(u64, &field, member, .little);
                hash.update(&field);
            }
        }
        return hash.finalResult();
    }

    pub fn receipt(self: Plan, node: u64, signing_key: [32]u8) !Receipt {
        const hash = try self.digest();
        if (std.mem.indexOfScalar(u64, self.source_voters, node) == null) return error.UnknownSourceVoter;
        return self.signSource(node, hash, signing_key);
    }

    fn signSource(self: Plan, node: u64, hash: [32]u8, key: [32]u8) Receipt {
        const native = self.native orelse return Receipt.sign(node, hash, key);
        return Receipt.signInDomain(node, hash, key, if (node == native.image_source)
            "Antfly Raft verified QuePaxa image seal v1"
        else
            "Antfly Raft verified QuePaxa prefix seal v1");
    }

    /// Binds native payload and provenance before either endpoint consumes it.
    pub fn verifyNativeImage(self: Plan, image: return_image.Image) !void {
        if (self.native == null or !@import("native_snapshot_delegate.zig").isNative(image.bytes))
            return error.WrongHandoffApplication;
        if (image.bytes.len > max_native_image_bytes or image.manifest.len > max_native_image_bytes - image.bytes.len)
            return error.HandoffSnapshotTooLarge;
        if (!std.mem.eql(u8, &try image.digest(), &self.snapshot_sha256)) return error.HandoffSnapshotMismatch;
    }

    /// Destination preflight. The caller must place the resulting origin at
    /// the approved Raft index and install the same image before serving.
    pub fn verifyNativeImport(self: Plan, target: u64, authorization: Authorization, receipts: []const Receipt, image: return_image.Image) ![32]u8 {
        if (std.mem.indexOfScalar(u64, self.target_voters, target) == null) return error.UnknownTargetVoter;
        const origin = try self.digest();
        if (!std.mem.eql(u8, &origin, &authorization.plan_digest)) return error.UnauthorizedHandoff;
        try self.verifySeals(receipts, authorization.verification_root);
        try self.verifyNativeImage(image);
        return origin;
    }

    /// The authenticated import defines the destination's initial log cut.
    pub fn nativeLogConfig(self: Plan, comptime Log: type, target: u64, authorization: Authorization, receipts: []const Receipt, image: return_image.Image) !Log.Config {
        const native = self.native orelse return error.WrongHandoffApplication;
        if (self.target_voters.len != Log.voter_count) return error.WrongSuccessor;
        const origin = try self.verifyNativeImport(target, authorization, receipts, image);
        return .{
            .node = target,
            .group = self.group,
            .epoch = 1,
            .members = self.target_voters[0..Log.voter_count].*,
            .application = self.application,
            .ordered_membership = true,
            .incarnation = native.metadata_incarnation,
            .snapshot_base = .{ .index = self.index, .hash = origin },
        };
    }

    /// Every source must be offline and durably sealed, including any old
    /// leader with local read or work authority. Each authenticator covers the exact
    /// migration plan and its signing voter.
    pub fn verifySeals(self: Plan, receipts: []const Receipt, verification_root: [32]u8) !void {
        const hash = try self.digest();
        if (receipts.len != self.source_voters.len) return error.IncompleteHandoff;
        var seen: [255]bool = @splat(false);
        for (receipts) |record| {
            const i = std.mem.indexOfScalar(u64, self.source_voters, record.node) orelse return error.UnknownSourceVoter;
            if (seen[i] or !std.mem.eql(u8, &hash, &record.plan)) return error.ConflictingHandoff;
            const expected = self.signSource(record.node, hash, voterKey(verification_root, self.group, record.node));
            if (!std.crypto.timing_safe.eql([32]u8, expected.authenticator, record.authenticator)) return error.InvalidHandoffReceipt;
            seen[i] = true;
        }
    }
};

/// Durable control-plane decision for this group incarnation, provisioned
/// separately from the snapshot and receipt package.
pub const Authorization = struct {
    plan_digest: [32]u8,
    verification_root: [32]u8,
};

pub const Receipt = struct {
    node: u64,
    plan: [32]u8,
    authenticator: [32]u8,

    fn sign(node: u64, plan_hash: [32]u8, key: [32]u8) Receipt {
        return signInDomain(node, plan_hash, key, "Antfly durable Raft source seal v1");
    }

    fn signVerifiedReturn(node: u64, plan_hash: [32]u8, key: [32]u8) Receipt {
        return signInDomain(node, plan_hash, key, "Antfly QuePaxa verified return image seal v1");
    }

    fn signReturnWitness(node: u64, plan_hash: [32]u8, key: [32]u8) Receipt {
        return signInDomain(node, plan_hash, key, "Antfly QuePaxa verified return history seal v1");
    }

    fn signInDomain(node: u64, plan_hash: [32]u8, key: [32]u8, domain: []const u8) Receipt {
        var mac = Mac.init(&key);
        mac.update(domain);
        var id: [8]u8 = undefined;
        std.mem.writeInt(u64, &id, node, .little);
        mac.update(&id);
        mac.update(&plan_hash);
        return .{ .node = node, .plan = plan_hash, .authenticator = mac.finalResult() };
    }

    pub const magic = "ARQ1";
    pub const Frame = [76]u8;

    pub fn frame(self: Receipt) Frame {
        var bytes: Frame = undefined;
        bytes[0..4].* = magic.*;
        std.mem.writeInt(u64, bytes[4..12], self.node, .little);
        bytes[12..44].* = self.plan;
        bytes[44..76].* = self.authenticator;
        return bytes;
    }
};

test "Raft handoff requires every distinct source on the same ordered destination and snapshot" {
    const plan: Plan = .{
        .migration = 89,
        .group = 2,
        .term = 7,
        .index = 11,
        .application = 1,
        .snapshot_sha256 = @splat(3),
        .source_voters = &.{ 10, 11, 12 },
        .target_voters = &.{ 30, 20, 40 },
    };
    const root: [32]u8 = @splat(21);
    var receipts: [3]Receipt = undefined;
    for ([_]u64{ 12, 10, 11 }, &receipts) |node, *out| out.* = try plan.receipt(node, voterKey(root, plan.group, node));
    try plan.verifySeals(&receipts, root);
    try std.testing.expectError(error.IncompleteHandoff, plan.verifySeals(receipts[0..2], root));
    var other = plan;
    other.target_voters = &.{ 20, 30, 40 };
    try std.testing.expectError(error.ConflictingHandoff, other.verifySeals(&receipts, root));
    other = plan;
    other.snapshot_sha256[0] ^= 1;
    try std.testing.expectError(error.ConflictingHandoff, other.verifySeals(&receipts, root));
    other = plan;
    other.source_voters = &.{ 11, 10, 12 };
    try std.testing.expectError(error.InvalidHandoffPlan, other.verifySeals(&receipts, root));
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.verifySeals(&receipts, @splat(0)));
    receipts[0].authenticator[0] ^= 1;
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.verifySeals(&receipts, root));
    receipts[0].authenticator[0] ^= 1;
    receipts[1] = receipts[0];
    try std.testing.expectError(error.ConflictingHandoff, plan.verifySeals(&receipts, root));
}

/// A return plan binds the complete transferred state to a fresh Raft
/// history. prefix_hash commits the entries preceding the terminal decision,
/// avoiding a circular hash dependency between the plan and the seal.
pub const ReturnPlan = struct {
    migration: u128,
    source_group: u64,
    source_epoch: u64,
    source_application: u64,
    source_incarnation: [32]u8,
    cut: u64,
    prefix_hash: [32]u8,
    target_group: u64,
    target_incarnation: [32]u8,
    source_voters: []const u64,
    target_voters: []const u64,
    /// Includes any application manifest using the return image hash contract.
    snapshot_sha256: [32]u8,
    /// Protected native plans bind the Raft checkpoint receipt stream.
    /// Clear plans retain the QuePaxa source-order digest.
    receipts_sha256: [32]u8,
    /// Executed slot-bound and windowed requests have durable outcomes, but
    /// their IDs cannot be reserved in the destination's opaque namespace.
    scoped_outcomes_sha256: ?[32]u8 = null,
    /// Voter responsible for reproducing the approved physical image. A null
    /// source requires every signer to reproduce the same bytes.
    image_source: ?u64 = null,
    /// The operator stages this same capability-bound plan on every target voter.
    identified_rows: bool = false,
    /// Only a designated producer may bind a randomized native transfer.
    /// Its pin travels with the plan through approval and cold recovery.
    protected_native: bool = false,
    capture_pin: ?[32]u8 = null,

    fn fieldsHash(self: ReturnPlan) !std.crypto.hash.sha2.Sha256 {
        if (self.migration == 0 or self.source_group == 0 or self.source_epoch == 0 or
            self.source_epoch == std.math.maxInt(u64) or self.source_application == 0 or
            self.cut == 0 or self.cut == std.math.maxInt(u64) or self.target_group == 0 or
            !validIncarnation(self.source_incarnation) or !validIncarnation(self.target_incarnation) or
            std.mem.eql(u8, &self.source_incarnation, &self.target_incarnation))
            return error.InvalidHandoffPlan;
        try validateReturnRoster(self.source_voters, false);
        try validateReturnRoster(self.target_voters, true);

        if (self.identified_rows and self.image_source == null) return error.InvalidHandoffPlan;
        if (self.protected_native and (!self.identified_rows or self.cut <= 1)) return error.InvalidHandoffPlan;
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        // Old nonempty exports have no lifetime proof in their stored rows.
        // Bind the projection rule in the plan itself, including on remount.
        // Only a legacy empty clear export can omit the replay domain.
        // Protected captures always bind the projection, even with zero rows.
        if (self.scoped_outcomes_sha256) |results| {
            hash.update("Antfly opaque replay with scoped outcomes v1");
            hash.update(&results);
        } else if (self.protected_native or !std.mem.eql(u8, &self.receipts_sha256, &try replayReceiptHash(&.{}, self.cut))) {
            hash.update("Antfly opaque replay v1");
        }
        if (self.image_source) |node| {
            if (std.mem.indexOfScalar(u64, self.source_voters, node) == null) return error.InvalidHandoffPlan;
            hash.update(if (self.protected_native)
                "Antfly QuePaxa to Raft cold handoff v4"
            else if (self.identified_rows)
                "Antfly QuePaxa to Raft cold handoff v3"
            else
                "Antfly QuePaxa to Raft cold handoff v2");
            hashInt(&hash, node);
        } else {
            hash.update("Antfly QuePaxa to Raft cold handoff v1");
        }
        hashInt(&hash, self.migration);
        for ([_]u64{ self.source_group, self.source_epoch, self.source_application, self.cut, self.target_group }) |field| {
            hashInt(&hash, field);
        }
        hash.update(&self.source_incarnation);
        hash.update(&self.target_incarnation);
        hash.update(&self.prefix_hash);
        hash.update(&self.snapshot_sha256);
        hash.update(&self.receipts_sha256);
        for ([_][]const u64{ self.source_voters, self.target_voters }) |members| {
            hashInt(&hash, @as(u8, @intCast(members.len)));
            for (members) |member| hashInt(&hash, member);
        }
        return hash;
    }

    /// Validate the roster and identities before capturing any table data.
    pub fn validateDraft(self: ReturnPlan) !void {
        if (self.capture_pin != null) return error.InvalidHandoffPlan;
        _ = try self.fieldsHash();
    }

    pub fn digest(self: ReturnPlan) ![32]u8 {
        if (self.protected_native != (self.capture_pin != null)) return error.InvalidHandoffPlan;
        var hash = try self.fieldsHash();
        if (self.capture_pin) |pin| hash.update(&pin);
        return hash.finalResult();
    }

    /// The pin covers the exact payload and application witness, receipt
    /// history, identities and destination. It grants no voting authority.
    /// The terminal decision, source attestations and readiness proofs bind
    /// the final digest, which also commits to the pin itself.
    pub fn captureAuthenticator(self: ReturnPlan, key: [32]u8) ![32]u8 {
        if (!self.protected_native) return error.InvalidHandoffPlan;
        var fields = try self.fieldsHash();
        var mac = Mac.init(&key);
        mac.update("Antfly QuePaxa protected native return capture v1");
        mac.update(&fields.finalResult());
        return mac.finalResult();
    }

    pub fn requireCapture(self: ReturnPlan, key: [32]u8) !void {
        const pin = self.capture_pin orelse return error.InvalidHandoffPlan;
        if (!std.crypto.timing_safe.eql([32]u8, pin, try self.captureAuthenticator(key)))
            return error.InvalidHandoffReceipt;
    }

    /// The caller pins the local application and committed history.
    pub fn attest(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, snapshot: []const u8, rows: []const ReplayReceipt, key: [32]u8) !Receipt {
        return self.attestImage(a, log, application, .{ .bytes = snapshot }, rows, key);
    }

    pub fn attestImage(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, snapshot: return_image.Image, rows: []const ReplayReceipt, key: [32]u8) !Receipt {
        if (self.image_source) |node| if (node != log.config.node) return error.MissingImageSourceAttestation;
        const hash = try self.verifyImageDigest(snapshot, rows);
        return self.attestLocalImage(a, log, application, rows, hash, key, false);
    }

    /// Verify the locally reproduced image against its approved digest.
    /// The target separately verifies the bytes it receives against that digest.
    pub fn attestApprovedImage(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, rows: []const ReplayReceipt, key: [32]u8) !Receipt {
        if (self.image_source) |node| {
            if (node != log.config.node) return error.MissingImageSourceAttestation;
        }
        const hash = try self.digest();
        if (!std.mem.eql(u8, &try self.receiptHash(rows), &self.receipts_sha256)) return error.ConflictingHandoff;
        return self.attestLocalImage(a, log, application, rows, hash, key, true);
    }

    fn attestLocalImage(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, rows: []const ReplayReceipt, hash: [32]u8, key: [32]u8, comptime allow_verified_record: bool) !Receipt {
        const applied = try self.verifyLocalHistory(a, log, application, rows, hash);
        if (self.protected_native) {
            // Never trust a clear image marker or re-encrypt a randomized
            // capture. The current producer must verify the original pin.
            try self.requireCapture(key);
        } else if (!allow_verified_record or !try application.hasVerifiedRaftReturnImage(hash)) {
            const image_hash = try application.raftReturnSnapshotHash(a, self.source_group, applied.index);
            if (!std.mem.eql(u8, &image_hash, &self.snapshot_sha256)) return error.ConflictingHandoff;
        }
        return Receipt.signVerifiedReturn(log.config.node, hash, key);
    }

    /// A witness checks only its own durable history and outcomes. The
    /// receiver separately requires the image producer's attestation.
    pub fn attestWitness(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, rows: []const ReplayReceipt, key: [32]u8) !Receipt {
        const node = self.image_source orelse return error.InvalidHandoffPlan;
        if (node == log.config.node) return error.InvalidHandoffReceipt;
        const hash = try self.digest();
        if (!std.mem.eql(u8, &try self.receiptHash(rows), &self.receipts_sha256)) return error.ConflictingHandoff;
        _ = try self.verifyLocalHistory(a, log, application, rows, hash);
        return Receipt.signReturnWitness(log.config.node, hash, key);
    }

    fn verifyLocalHistory(self: ReturnPlan, a: std.mem.Allocator, log: anytype, application: anytype, rows: []const ReplayReceipt, hash: [32]u8) !AppliedCut {
        const Application = switch (@typeInfo(@TypeOf(application))) {
            .pointer => |ptr| ptr.child,
            else => @TypeOf(application),
        };
        if (comptime @hasDecl(Application, "raftReturnProtected")) {
            if (self.protected_native != try application.raftReturnProtected()) return error.WrongHandoffApplication;
        } else if (self.protected_native) return error.WrongHandoffApplication;
        // The physical image embeds the pre-seal index. Witnesses can check
        // the journal after applying the terminal entry as well.
        const before_seal = self.cut - 1;
        const image_producer = self.image_source == @as(?u64, log.config.node);
        const history = try log.handoffInfo(a);
        const terminal = try log.raftReturn(a);
        const applied = try application.raftReturnAppliedCut(self.source_group, self.source_application);
        const incarnation = history.incarnation orelse return error.ConflictingHandoff;
        if (history.group != self.source_group or history.epoch != self.source_epoch or
            history.application != self.source_application or history.anchor.index != self.cut or
            (applied.index != before_seal and (image_producer or applied.index != self.cut)) or
            terminal.cut != self.cut or
            std.mem.indexOfScalar(u64, self.source_voters, log.config.node) == null or
            !std.mem.eql(u8, &try log.prefixHash(applied.index), &applied.hash) or
            !std.mem.eql(u8, &incarnation, &self.source_incarnation) or
            !std.mem.eql(u8, &terminal.plan_digest, &hash) or
            !std.mem.eql(u64, &log.config.members, self.source_voters) or
            !std.mem.eql(u8, &try log.prefixHash(before_seal), &self.prefix_hash))
            return error.ConflictingHandoff;

        var offset: u64 = if (log.config.snapshot_base) |base| base.index else 0;
        var prefix = try log.prefixHash(offset);
        var scoped: ScopedOutcomes = .{};
        var matched: usize = 0;
        while (offset < before_seal) {
            const entry = (try log.next(a, offset)) orelse return error.IncompleteHandoff;
            defer entry.content.deinit(a);
            offset = entry.slot.index;
            prefix = entry.extendPrefix(prefix);
            if (entry.disposition != .execute) continue;
            const outcome = try application.raftReturnOutcome(self.source_group, offset, entry.value, prefix);
            const expected = (try scoped.observe(entry, &outcome)) orelse continue;
            if (matched == rows.len) return error.IncompleteHandoff;
            const row = rows[matched];
            if (row.index != expected.index or row.request != expected.request or row.value != expected.value or
                !std.meta.eql(row.request_digest, expected.request_digest) or !std.mem.eql(u8, row.outcome, expected.outcome))
                return error.ConflictingHandoff;
            matched += 1;
        }
        if (matched != rows.len or !std.meta.eql(scoped.finish(), self.scoped_outcomes_sha256))
            return error.ConflictingHandoff;
        return applied;
    }

    /// Verify against separately provisioned authorization. The receiver also
    /// checks that it is opening a fresh root with this plan's target identity.
    pub fn verify(self: ReturnPlan, authorization: Authorization, seals: []const Receipt, snapshot: []const u8, rows: []const ReplayReceipt) !void {
        return self.verifyImage(authorization, seals, .{ .bytes = snapshot }, rows);
    }

    pub fn verifyImage(self: ReturnPlan, authorization: Authorization, seals: []const Receipt, snapshot: return_image.Image, rows: []const ReplayReceipt) !void {
        const hash = try self.verifyImageDigest(snapshot, rows);
        try self.requireSeals(hash, authorization, seals);
    }

    /// Only checks the approved source decision. An offline lineage audit
    /// must also authenticate the independently retained image and rows.
    pub fn verifySeals(self: ReturnPlan, authorization: Authorization, seals: []const Receipt) !void {
        try self.requireSeals(try self.digest(), authorization, seals);
    }

    fn requireSeals(self: ReturnPlan, hash: [32]u8, authorization: Authorization, seals: []const Receipt) !void {
        if (!std.mem.eql(u8, &hash, &authorization.plan_digest)) return error.ConflictingHandoff;
        if (self.protected_native)
            try self.requireCapture(voterKey(authorization.verification_root, self.source_group, self.image_source.?));
        if (seals.len <= self.source_voters.len / 2 or seals.len > self.source_voters.len) return error.IncompleteHandoff;
        var seen: [255]bool = @splat(false);
        for (seals) |record| {
            const i = std.mem.indexOfScalar(u64, self.source_voters, record.node) orelse return error.UnknownSourceVoter;
            if (seen[i]) return error.ConflictingHandoff;
            try self.verifyReceipt(hash, authorization.verification_root, record);
            seen[i] = true;
        }
        if (self.image_source) |source| {
            const i = std.mem.indexOfScalar(u64, self.source_voters, source).?;
            if (!seen[i]) return error.MissingImageSourceAttestation;
        }
    }

    fn verifyReceipt(self: ReturnPlan, hash: [32]u8, root: [32]u8, record: Receipt) !void {
        if (!std.mem.eql(u8, &hash, &record.plan)) return error.ConflictingHandoff;
        const key = voterKey(root, self.source_group, record.node);
        const expected = if (self.image_source != null and self.image_source.? != record.node)
            Receipt.signReturnWitness(record.node, hash, key)
        else
            Receipt.signVerifiedReturn(record.node, hash, key);
        if (!std.crypto.timing_safe.eql([32]u8, expected.authenticator, record.authenticator)) return error.InvalidHandoffReceipt;
    }

    pub fn requireImageClass(self: ReturnPlan, snapshot: return_image.Image) !void {
        if (!self.identified_rows) return;
        const native = @import("native_snapshot_delegate.zig");
        native.Image.requireNative(self.protected_native, snapshot.manifest, snapshot.bytes) catch return error.WrongHandoffApplication;
    }

    pub fn receiptHash(self: ReturnPlan, rows: []const ReplayReceipt) ![32]u8 {
        if (self.protected_native) return protectedReceiptHash(rows, self.cut);
        return replayReceiptHash(rows, self.cut);
    }

    fn verifyImageDigest(self: ReturnPlan, snapshot: return_image.Image, rows: []const ReplayReceipt) ![32]u8 {
        try self.requireImageClass(snapshot);
        const hash = try self.digest();
        const image_hash = try snapshot.digest();
        if (!std.mem.eql(u8, &image_hash, &self.snapshot_sha256) or
            !std.mem.eql(u8, &try self.receiptHash(rows), &self.receipts_sha256))
            return error.ConflictingHandoff;
        return hash;
    }
};

pub const AppliedCut = struct { index: u64, hash: [32]u8 };

/// An application-supplied encoding of the exact durable command result.
/// In particular, a rejected command still consumes its original request ID.
pub const ReplayReceipt = struct {
    index: u64,
    request: u128,
    value: u256,
    outcome: []const u8,
    request_digest: ?request_envelope.Digest = null,
};

/// The log authenticates each command's digest domain before returning it.
/// Only opaque commands own a durable ID across a change of consensus engine.
/// The prefix covers every value but does not cover application rejections.
pub const ScopedOutcomes = struct {
    hash: ?std.crypto.hash.sha2.Sha256 = null,

    /// Observe one executed decision. The returned receipt borrows outcome.
    pub fn observe(self: *ScopedOutcomes, entry: anytype, outcome: *const [4]u8) !?ReplayReceipt {
        const request = entry.content.request;
        const bytes = entry.content.bytes();
        const fingerprint = try request_envelope.fromAdmitted(bytes);
        if (entry.request_class == .control) return error.ConflictingHandoff;
        if (entry.request_class == .command) return .{
            .index = entry.slot.index,
            .request = request,
            .value = entry.value,
            .outcome = outcome,
            .request_digest = fingerprint,
        };
        if (self.hash == null) {
            self.hash = std.crypto.hash.sha2.Sha256.init(.{});
            self.hash.?.update("Antfly QuePaxa scoped outcomes v1");
        }
        hashInt(&self.hash.?, entry.slot.index);
        hashInt(&self.hash.?, entry.value);
        self.hash.?.update(outcome);
        return null;
    }

    pub fn finish(self: *ScopedOutcomes) ?[32]u8 {
        return if (self.hash) |*hash| hash.finalResult() else null;
    }
};

pub fn hasRequestDigests(rows: []const ReplayReceipt) bool {
    for (rows) |row| if (row.request_digest != null) return true;
    return false;
}

pub const max_protected_receipts = 4096;

/// Keep source rows in decision order for witness replay. Only the row
/// indices need sorting for Raft's request-ordered manifest. The caller
/// owns both slices and must keep them immutable through serialization.
pub const OrderedReceipts = struct {
    const codec = @import("return_receipts.zig");

    rows: []const ReplayReceipt,
    slots: []const u32,
    cut: u64,
    digest: [32]u8,
    identified: bool,

    pub fn forProtectedReturn(rows: []const ReplayReceipt, cut: u64, storage: *[max_protected_receipts]u32) !OrderedReceipts {
        if (cut <= 1 or cut == std.math.maxInt(u64)) return error.InvalidHandoffPlan;
        if (rows.len > storage.len) return error.HandoffEntryLimitExceeded;
        return init(rows, cut, storage[0..rows.len]) catch return error.InvalidHandoffPlan;
    }

    pub fn init(rows: []const ReplayReceipt, cut: u64, slots: []u32) !OrderedReceipts {
        if (slots.len != rows.len or rows.len > std.math.maxInt(u32)) return error.HandoffEntryLimitExceeded;
        var previous: u64 = 0;
        for (rows, slots, 0..) |row, *slot, i| {
            if (row.index <= previous or row.index >= cut) return error.InvalidHandoffPlan;
            if (row.outcome.len != 4) return error.UnsupportedReturnOutcome;
            previous = row.index;
            slot.* = @intCast(i);
        }
        std.mem.sortUnstable(u32, slots, rows, struct {
            fn lessThan(source: []const ReplayReceipt, left: u32, right: u32) bool {
                return source[left].request < source[right].request;
            }
        }.lessThan);
        var stream = codec.Stream.init();
        var raw: [codec.max_record_len]u8 = undefined;
        defer std.crypto.secureZero(u8, &raw);
        for (slots) |slot| {
            const row = rows[slot];
            const key = codec.keyFor(row.request);
            // Stream.add rejects duplicate IDs for both new and stored data.
            try stream.add(cut, &key, encode(row, &raw));
        }
        return .{ .rows = rows, .slots = slots, .cut = cut, .digest = stream.finish(), .identified = stream.identified };
    }

    fn encode(row: ReplayReceipt, raw: *[codec.max_record_len]u8) []const u8 {
        return codec.encodeRecord(raw, row.index, row.value, row.outcome[0..4].*, row.request_digest);
    }

    /// One fixed record of scratch. Never allocate a second plaintext
    /// copy of the replay log while projecting an authenticated transfer.
    pub fn write(self: OrderedReceipts, writer: *std.Io.Writer, comptime writeControl: anytype) !void {
        var raw: [codec.max_record_len]u8 = undefined;
        defer std.crypto.secureZero(u8, &raw);
        for (self.slots) |slot| {
            const row = self.rows[slot];
            const key = codec.keyFor(row.request);
            try writeControl(writer, &key, encode(row, &raw));
        }
    }
};

pub fn protectedReceiptHash(rows: []const ReplayReceipt, cut: u64) ![32]u8 {
    var storage: [max_protected_receipts]u32 = undefined;
    return (try OrderedReceipts.forProtectedReturn(rows, cut, &storage)).digest;
}

pub fn replayReceiptHash(rows: []const ReplayReceipt, cut: u64) ![32]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    const identified = hasRequestDigests(rows);
    hash.update(if (identified) "Antfly QuePaxa replay receipts v2" else "Antfly QuePaxa replay receipts v1");
    hashInt(&hash, @as(u64, @intCast(rows.len)));
    var prior: u64 = 0;
    for (rows) |row| {
        if (row.index <= prior or row.index >= cut) return error.InvalidHandoffPlan;
        hashInt(&hash, row.index);
        hashInt(&hash, row.request);
        hashInt(&hash, row.value);
        hashInt(&hash, @as(u64, @intCast(row.outcome.len)));
        hash.update(row.outcome);
        if (identified) {
            hashInt(&hash, @as(u8, @intFromBool(row.request_digest != null)));
            if (row.request_digest) |fingerprint| hash.update(&fingerprint);
        }
        prior = row.index;
    }
    return hash.finalResult();
}

fn hashInt(hash: *std.crypto.hash.sha2.Sha256, value: anytype) void {
    const T = @TypeOf(value);
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    hash.update(&bytes);
}

fn validateReturnRoster(members: []const u64, ordered: bool) !void {
    if (members.len == 0 or members.len > 255) return error.InvalidHandoffPlan;
    var previous: u64 = 0;
    for (members, 0..) |member, i| {
        if (member == 0 or (ordered and member <= previous) or
            (!ordered and std.mem.indexOfScalar(u64, members[0..i], member) != null))
            return error.InvalidHandoffPlan;
        previous = member;
    }
}

fn validIncarnation(incarnation: [32]u8) bool {
    return !std.mem.allEqual(u8, &incarnation, '0') and
        for (incarnation) |byte| {
            if (!std.ascii.isDigit(byte) and !(byte >= 'a' and byte <= 'f')) break false;
        } else true;
}

test "QuePaxa protected native return commits source-ordered receipts in Raft request order" {
    const t = std.testing;
    var rows = [_]ReplayReceipt{
        .{ .index = 2, .request = 257, .value = 0x1234, .outcome = &.{ 0, 0, 0, 0 }, .request_digest = @splat(0xa5) },
        .{ .index = 4, .request = 2, .value = 0x5678, .outcome = &.{ 1, 2, 3, 4 } },
    };
    const wire = @import("return_receipts.zig");
    const Copy = struct {
        fn control(w: *std.Io.Writer, key: []const u8, record: []const u8) !void {
            try w.writeAll(key);
            try w.writeAll(record);
        }
    };
    var slots: [max_protected_receipts]u32 = undefined;
    const ordered = try OrderedReceipts.forProtectedReturn(&rows, 5, &slots);
    try t.expectEqualSlices(u32, &.{ 1, 0 }, ordered.slots);
    try t.expect(ordered.identified);
    const first_size = @sizeOf(wire.Key) + wire.max_record_len - @sizeOf(request_envelope.Digest);
    var sink: [first_size + @sizeOf(wire.Key) + wire.max_record_len]u8 = undefined;
    var short = std.Io.Writer.fixed(sink[0 .. sink.len - 1]);
    try t.expectError(error.WriteFailed, ordered.write(&short, Copy.control));
    var complete = std.Io.Writer.fixed(&sink);
    try ordered.write(&complete, Copy.control);
    try t.expectEqual(sink.len, complete.end);
    var replay = wire.Stream.init();
    try replay.add(5, sink[0..@sizeOf(wire.Key)], sink[@sizeOf(wire.Key)..first_size]);
    try replay.add(5, sink[first_size..][0..@sizeOf(wire.Key)], sink[first_size + @sizeOf(wire.Key) ..]);
    try t.expectEqual(ordered.digest, replay.finish());
    // Raft hashes request 2 before 257 and includes the optional fingerprint
    // in the record length. Clear history preserves both source-order domains.
    try t.expectEqualStrings("9fb37253d2d5df27d915118c935aef02b26b4dc9841c114ec3131cae362e8251", &std.fmt.bytesToHex(try protectedReceiptHash(&.{}, 2), .lower));
    try t.expectEqualStrings("559a203fbbeed5bd55ee97a53414dcc68ebb23dc9f00f3e64168fd28722d55a1", &std.fmt.bytesToHex(try protectedReceiptHash(&rows, 5), .lower));
    try t.expectEqualStrings("4f5e48662b29c73780f7249ec05e223bf8150c202a385fe243688b3e024d8be2", &std.fmt.bytesToHex(try replayReceiptHash(&rows, 5), .lower));
    rows[0].request_digest = null;
    try t.expectEqualStrings("714781ceef3d724fd95a32ec7d6818b2e21bf516cd841f3a247e6d8d5ac984d2", &std.fmt.bytesToHex(try protectedReceiptHash(&rows, 5), .lower));
    try t.expectEqualStrings("94d46129ba2dbb62799d3868f39d315b5135a0bd73a9c5edec657476f606b9a8", &std.fmt.bytesToHex(try replayReceiptHash(&rows, 5), .lower));
}

test "QuePaxa protected native return validates source order and outcome width before projection" {
    const t = std.testing;
    var rows = [_]ReplayReceipt{
        .{ .index = 2, .request = 8, .value = 1, .outcome = &.{ 0, 0, 0, 0 } },
        .{ .index = 3, .request = 4, .value = 2, .outcome = &.{ 1, 0, 0, 0 } },
    };
    try t.expectError(error.InvalidHandoffPlan, protectedReceiptHash(&.{}, 1));
    try t.expectError(error.InvalidHandoffPlan, protectedReceiptHash(&rows, 3));
    for ([_]u64{ 0, 3, 4 }) |index| {
        rows[0].index = index;
        try t.expectError(error.InvalidHandoffPlan, protectedReceiptHash(&rows, 5));
    }
    rows[0].index = 2;
    for ([_][]const u8{ "abc", "abcde" }) |outcome| {
        rows[0].outcome = outcome;
        try t.expectError(error.InvalidHandoffPlan, protectedReceiptHash(&rows, 5));
        _ = try replayReceiptHash(&rows, 5);
    }
}

test "QuePaxa protected native return bounds receipt sorting and rejects duplicate request IDs" {
    const t = std.testing;
    const rows = try t.allocator.alloc(ReplayReceipt, max_protected_receipts + 1);
    defer t.allocator.free(rows);
    // A high snapshot base does not consume the protected suffix budget.
    const base = 9000;
    const cut = base + max_protected_receipts + 2;
    for (rows, 0..) |*row, i| {
        row.* = .{ .index = base + i + 1, .request = rows.len - i, .value = i, .outcome = &.{ 0, 0, 0, 0 } };
    }
    const full = rows[0..max_protected_receipts];
    try t.expectEqualStrings("db83e568e2a7cd2774e8f5bd14776575a50526e67af44a4dff104f5acde28367", &std.fmt.bytesToHex(try protectedReceiptHash(full, cut), .lower));
    try t.expectEqual(@as(u128, rows.len), full[0].request);
    try t.expectError(error.HandoffEntryLimitExceeded, protectedReceiptHash(rows, cut));
    full[full.len - 1].request = full[0].request;
    try t.expectError(error.InvalidHandoffPlan, protectedReceiptHash(full, cut));
}

test "QuePaxa protected native return pins cannot change modes, source identity or approved history" {
    const a = std.testing.allocator;
    const clear = try std.json.parseFromSlice(ReturnPlan, a,
        \\{"migration":89,"source_group":2,"source_epoch":1,"source_application":4,
        \\"source_incarnation":"11111111111111111111111111111111","cut":3,
        \\"prefix_hash":"pppppppppppppppppppppppppppppppp","target_group":2,
        \\"target_incarnation":"22222222222222222222222222222222",
        \\"source_voters":[3,1,2],"target_voters":[4,5,6],"image_source":3,"identified_rows":true,
        \\"snapshot_sha256":"ssssssssssssssssssssssssssssssss","receipts_sha256":"rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr"}
    , .{});
    defer clear.deinit();
    var plan = clear.value;
    plan.protected_native = false;
    plan.capture_pin = null;
    const original = try clear.value.digest();
    try std.testing.expectEqual(original, try plan.digest());
    try std.testing.expectEqualStrings("04ba01fca2c93266833a2978da0e1af81c9c5961722bacaaed79220d869e38f8", &std.fmt.bytesToHex(original, .lower));
    plan.protected_native = true;
    try std.testing.expectError(error.InvalidHandoffPlan, plan.digest());
    const key = voterKey(@splat(7), 2, 3);
    plan.capture_pin = try plan.captureAuthenticator(key);
    const approved = try plan.digest();
    try std.testing.expectEqualStrings("3a62274ed13b1e8fc2f6d1dc47f483a21bcc7c90570d2970080514a0736fcb1c", &std.fmt.bytesToHex(plan.capture_pin.?, .lower));
    try std.testing.expectEqualStrings("f5977e59b120bbd6333cf0e78def7983151b2573662b9a802436ae17e2abf44f", &std.fmt.bytesToHex(approved, .lower));
    try std.testing.expect(!std.mem.eql(u8, &original, &approved));
    try plan.requireCapture(key);

    // Also consumed by scripts/test_native_return_inventory.py. A plan with
    // the same imported receipts cannot add or drop scoped outcomes.
    var scoped = plan;
    scoped.scoped_outcomes_sha256 = @as([32]u8, @splat('o'));
    try std.testing.expectError(error.InvalidHandoffReceipt, scoped.requireCapture(key));
    scoped.capture_pin = try scoped.captureAuthenticator(key);
    try std.testing.expectEqualStrings("0391ae7b43ddfb4dc022e595a622b27f08fd025cd2022a7c7e5c1fa5934dfa28", &std.fmt.bytesToHex(scoped.capture_pin.?, .lower));
    try std.testing.expectEqualStrings("7fcc4cad657d7f0ee17e43017d3a1e5efa0c8e3791de201148bf1274413d0ca8", &std.fmt.bytesToHex(try scoped.digest(), .lower));
    try scoped.requireCapture(key);
    scoped.scoped_outcomes_sha256 = null;
    try std.testing.expectError(error.InvalidHandoffReceipt, scoped.requireCapture(key));

    var crossed = plan;
    crossed.protected_native = false;
    try std.testing.expectError(error.InvalidHandoffPlan, crossed.digest());
    crossed = plan;
    crossed.identified_rows = false;
    try std.testing.expectError(error.InvalidHandoffPlan, crossed.digest());
    crossed = plan;
    crossed.image_source = null;
    try std.testing.expectError(error.InvalidHandoffPlan, crossed.digest());
    crossed = plan;
    crossed.image_source = 1;
    try std.testing.expectError(error.InvalidHandoffReceipt, crossed.requireCapture(key));
    crossed = plan;
    crossed.source_voters = &.{ 1, 3, 2 };
    try std.testing.expectError(error.InvalidHandoffReceipt, crossed.requireCapture(key));
    inline for (.{ "migration", "source_group", "source_epoch", "source_application", "cut", "target_group" }) |field| {
        crossed = plan;
        @field(crossed, field) += 1;
        try std.testing.expectError(error.InvalidHandoffReceipt, crossed.requireCapture(key));
    }
    inline for (.{ "source_incarnation", "target_incarnation", "prefix_hash", "snapshot_sha256", "receipts_sha256" }) |field| {
        crossed = plan;
        @field(crossed, field)[0] = 'a';
        try std.testing.expectError(error.InvalidHandoffReceipt, crossed.requireCapture(key));
    }
    crossed = plan;
    crossed.capture_pin.?[0] ^= 1;
    try std.testing.expect(!std.mem.eql(u8, &approved, &try crossed.digest()));
    try std.testing.expectError(error.InvalidHandoffReceipt, crossed.requireCapture(key));
}

test "QuePaxa return authenticates the target, snapshot and complete original command receipts" {
    const qp = @import("quepaxa");
    const a = std.testing.allocator;
    const Log = qp.ReplicaLog(3, qp.testing.MemoryWal);
    const members = [3]u64{ 3, 1, 2 };
    const source = "11111111111111111111111111111111".*;
    const snapshot = "counter=1";
    const value = Log.digest(5, "increment");
    const success = [_]u8{ 0, 0, 0, 0 };
    const rows = [_]ReplayReceipt{.{ .index = 1, .request = 5, .value = value, .outcome = &success }};
    const Application = struct {
        cut: AppliedCut,
        value: u256,
        prefix: [32]u8,
        outcome: [4]u8,
        snapshot_hash: [32]u8,

        pub fn raftReturnAppliedCut(self: @This(), group: u64, application: u64) !AppliedCut {
            try std.testing.expectEqual(41, group);
            try std.testing.expectEqual(5, application);
            return self.cut;
        }

        pub fn raftReturnOutcome(self: @This(), group: u64, index: u64, digest: u256, prefix: [32]u8) ![4]u8 {
            try std.testing.expectEqual(41, group);
            try std.testing.expectEqual(1, index);
            try std.testing.expectEqual(self.value, digest);
            try std.testing.expectEqual(self.prefix, prefix);
            return self.outcome;
        }

        pub fn raftReturnSnapshotHash(self: @This(), _: std.mem.Allocator, group: u64, index: u64) ![32]u8 {
            try std.testing.expectEqual(41, group);
            try std.testing.expectEqual(self.cut.index, index);
            return self.snapshot_hash;
        }
    };
    var wals: [3]qp.testing.MemoryWal = @splat(.{ .allocator = a });
    defer for (&wals) |*wal| wal.deinit();
    var logs: [3]Log = undefined;
    var initialized: usize = 0;
    defer for (logs[0..initialized]) |*log| log.deinit();
    for (&logs, &wals, members) |*log, *wal, id| {
        log.* = try Log.create(a, wal, .{ .node = id, .group = 41, .epoch = 1, .application = 5, .incarnation = source, .members = members, .ordered_membership = true });
        initialized += 1;
        try log.retain(value, 5, "increment");
        try log.learnFrom(3, try log.slot(1), value);
        try log.learnFrom(3, try log.slot(2), value);
    }
    var plan: ReturnPlan = .{
        .migration = 91,
        .source_group = 41,
        .source_epoch = 1,
        .source_application = 5,
        .source_incarnation = source,
        .prefix_hash = try logs[0].prefixHash(2),
        .cut = 3,
        .target_group = 41,
        .target_incarnation = "22222222222222222222222222222222".*,
        .source_voters = &members,
        .target_voters = &.{ 4, 5, 6 },
        .snapshot_sha256 = undefined,
        .receipts_sha256 = try replayReceiptHash(&rows, 3),
    };
    std.crypto.hash.sha2.Sha256.hash(snapshot, &plan.snapshot_sha256, .{});
    const root: [32]u8 = @splat(81);
    const auth: Authorization = .{ .plan_digest = try plan.digest(), .verification_root = root };
    const terminal: Log.RaftReturn = .{ .cut = 3, .plan_digest = auth.plan_digest };
    const bytes = try terminal.encode(2);
    var seals: [2]Receipt = undefined;
    for (logs[0..seals.len], &seals) |*log, *seal| {
        try log.retain(Log.sealDigest(&bytes), 0, &bytes);
        try log.learnFrom(3, try log.slot(3), Log.sealDigest(&bytes));
        const key = voterKey(root, plan.source_group, log.config.node);
        const hash = try log.prefixHash(3);
        var application: Application = .{
            .cut = .{ .index = 2, .hash = hash },
            .value = value,
            .prefix = try log.prefixHash(1),
            .outcome = success,
            .snapshot_hash = plan.snapshot_sha256,
        };
        try std.testing.expectError(error.ConflictingHandoff, plan.attest(a, log, application, snapshot, &rows, key));
        application.cut.index = 3;
        seal.* = try plan.attest(a, log, application, snapshot, &rows, key);
        // A terminal decision can pin a plan containing a false receipt.
        // The application journal, independently of that decision, must agree.
        application.outcome[0] ^= 1;
        try std.testing.expectError(error.ConflictingHandoff, plan.attest(a, log, application, snapshot, &rows, key));
        application.outcome = success;
        application.snapshot_hash[0] ^= 1;
        try std.testing.expectError(error.ConflictingHandoff, plan.attest(a, log, application, snapshot, &rows, key));
    }
    try plan.verify(auth, &seals, snapshot, &rows);
    // The old signed projection omitted the request class. Even a correctly
    // signed legacy package cannot prove this nonempty set was opaque at mount.
    var prior: Authorization = .{ .verification_root = root, .plan_digest = undefined };
    _ = try std.fmt.hexToBytes(&prior.plan_digest, "66d25496df802bac85b8aa6a39c2e46a5489d3c45a45e823d15e67e152f2224a");
    const prior_seals = [_]Receipt{
        Receipt.signVerifiedReturn(3, prior.plan_digest, voterKey(root, 41, 3)),
        Receipt.signVerifiedReturn(1, prior.plan_digest, voterKey(root, 41, 1)),
    };
    try std.testing.expectError(error.ConflictingHandoff, plan.verify(prior, &prior_seals, snapshot, &rows));
    var empty = plan;
    empty.cut = 1;
    empty.prefix_hash = @splat(0);
    empty.receipts_sha256 = try replayReceiptHash(&.{}, 1);
    try std.testing.expectEqualStrings("95a7e429ba0eeaa47971c52512e2e81a3a51f041d009196d4f3a234d844f6877", &std.fmt.bytesToHex(try empty.digest(), .lower));
    try std.testing.expectError(error.IncompleteHandoff, plan.verify(auth, seals[0..1], snapshot, &rows));
    try std.testing.expectError(error.ConflictingHandoff, plan.verify(auth, &.{ seals[0], seals[0] }, snapshot, &rows));
    var corrupted = seals;
    corrupted[1].authenticator[0] ^= 1;
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.verify(auth, &corrupted, snapshot, &rows));
    const legacy = Receipt.sign(seals[1].node, auth.plan_digest, voterKey(root, plan.source_group, seals[1].node));
    try std.testing.expectError(error.InvalidHandoffReceipt, plan.verify(auth, &.{ seals[0], legacy }, snapshot, &rows));
    try std.testing.expectError(error.ConflictingHandoff, plan.verify(auth, &seals, "counter=0", &rows));
    try std.testing.expectError(error.ConflictingHandoff, plan.verify(auth, &seals, snapshot, &.{}));
    var altered = rows;
    altered[0].outcome = "rejected";
    try std.testing.expectError(error.ConflictingHandoff, plan.verify(auth, &seals, snapshot, &altered));
    var redirected = plan;
    redirected.target_incarnation = "33333333333333333333333333333333".*;
    try std.testing.expectError(error.ConflictingHandoff, redirected.verify(auth, &seals, snapshot, &rows));

    // Exercise a different terminal decision on the remaining fixture log.
    // Even with that decision, the signer can prove the first receipt is missing.
    plan.receipts_sha256 = try replayReceiptHash(&.{}, 3);
    const missing: Log.RaftReturn = .{ .cut = 3, .plan_digest = try plan.digest() };
    const missing_bytes = try missing.encode(2);
    try logs[2].retain(Log.sealDigest(&missing_bytes), 0, &missing_bytes);
    try logs[2].learnFrom(1, try logs[2].slot(3), Log.sealDigest(&missing_bytes));
    const application: Application = .{
        .cut = .{ .index = 3, .hash = try logs[2].prefixHash(3) },
        .value = value,
        .prefix = try logs[2].prefixHash(1),
        .outcome = success,
        .snapshot_hash = plan.snapshot_sha256,
    };
    try std.testing.expectError(error.IncompleteHandoff, plan.attest(a, &logs[2], application, snapshot, &.{}, voterKey(root, plan.source_group, 2)));
}

test "QuePaxa return keeps only opaque IDs but witnesses every scoped outcome" {
    const qp = @import("quepaxa");
    const checkpoint = @import("replication_checkpoint");
    const returns = @import("return_export.zig");
    const Log = qp.ReplicaLog(3, qp.testing.MemoryWal);
    const a = std.testing.allocator;
    const snapshot = "state after every command";
    const rejection = [4]u8{ 2, 0, 0, 0 };
    const Application = struct {
        log: *Log,
        applied: u64,
        changed: ?u64 = null,

        pub fn raftReturnAppliedCut(self: *@This(), _: u64, _: u64) !AppliedCut {
            return .{ .index = self.applied, .hash = try self.log.prefixHash(self.applied) };
        }

        pub fn raftReturnOutcome(self: *@This(), _: u64, index: u64, value: u256, prefix: [32]u8) ![4]u8 {
            try std.testing.expectEqual((try self.log.committedPosition(index)).value, value);
            try std.testing.expectEqual(try self.log.prefixHash(index), prefix);
            try std.testing.expect(index <= 4);
            if (self.changed == index) return .{ 1, 0, 0, 0 };
            return if (index == 4) rejection else [4]u8{ 0, 0, 0, 0 };
        }

        pub fn raftReturnProtected(_: *const @This()) !bool {
            return false;
        }

        pub fn prepareReturnSource(self: *@This(), group: u64, index: u64, protected: bool) !checkpoint.Pin {
            try std.testing.expectEqual(41, group);
            try std.testing.expectEqual(self.applied, index);
            try std.testing.expect(!protected);
            return .{ .ptr = self, .vtable = &.{ .materialize = materialize, .deinit = deinit } };
        }

        fn materialize(_: *anyopaque, alloc: std.mem.Allocator) anyerror!checkpoint.Materialization {
            return .{ .bytes = try alloc.dupe(u8, snapshot) };
        }

        fn deinit(_: *anyopaque) void {}

        pub fn raftReturnSnapshotHash(_: *@This(), _: std.mem.Allocator, _: u64, _: u64) ![32]u8 {
            return (return_image.Image{ .bytes = snapshot }).digest();
        }
    };

    const request = Log.slotBoundRequest(1, 9);
    try std.testing.expectEqual(request, Log.windowedRequest(1, 9));
    const windowed = try request_envelope.Statement.encodeWindowed(a, @splat(13), "{\"row\":1}");
    defer a.free(windowed);
    const fingerprint: request_envelope.Digest = @splat(42);
    const command = try request_envelope.Statement.encode(a, request, fingerprint, "{\"row\":2}");
    defer a.free(command);
    const destination: returns.Destination = .{
        .migration = 92,
        .group = 41,
        .incarnation = "22222222222222222222222222222222".*,
        .voters = &.{ 4, 5, 6 },
        .image_source = 1,
    };
    var wals: [2]qp.testing.MemoryWal = @splat(.{ .allocator = a });
    defer for (&wals) |*wal| wal.deinit();
    var logs: [2]Log = undefined;
    var initialized: usize = 0;
    defer for (logs[0..initialized]) |*log| log.deinit();
    for (&logs, &wals, 1..) |*log, *wal, node| {
        log.* = try Log.create(a, wal, .{
            .node = node,
            .members = .{ 1, 2, 3 },
            .group = 41,
            .epoch = 1,
            .application = 5,
            .incarnation = "11111111111111111111111111111111".*,
            .ordered_membership = true,
        });
        initialized += 1;
        try log.catchUp(3, try log.slot(1), Log.slotBoundDigest(request, "slot"), request, "slot");
        try log.catchUp(3, try log.slot(2), Log.windowedDigest(request, windowed), request, windowed);
        // A windowed-only numeric ID must also remain free for a future opaque command.
        try log.catchUp(3, try log.slot(3), Log.windowedDigest(17, "window"), 17, "window");
    }
    var source: Application = .{ .log = &logs[0], .applied = 3 };
    {
        var scoped = try (try returns.pin(a, source.log, &source, destination, 3)).materialize(1024);
        defer scoped.deinit();
        try std.testing.expectEqual(0, scoped.receipts.len);
        try std.testing.expect(scoped.plan.scoped_outcomes_sha256 != null);
    }
    for (&logs) |*log| {
        try log.catchUp(3, try log.slot(4), Log.digest(request, command), request, command);
        try log.catchUp(3, try log.slot(5), Log.digest(request, command), request, command);
    }
    source.applied = 5;
    var draft = try (try returns.pin(a, source.log, &source, destination, 5)).materialize(1024);
    defer draft.deinit();
    const plan = draft.plan;
    const rows = draft.receipts;
    try std.testing.expectEqual(try source.log.prefixHash(5), plan.prefix_hash);
    try std.testing.expectEqual(1, rows.len);
    try std.testing.expectEqual(request, rows[0].request);
    try std.testing.expectEqual(4, rows[0].index);
    try std.testing.expectEqual(Log.digest(request, command), rows[0].value);
    try std.testing.expectEqual(fingerprint, rows[0].request_digest.?);
    try std.testing.expectEqualSlices(u8, &rejection, rows[0].outcome);

    const auth: Authorization = .{ .plan_digest = try plan.digest(), .verification_root = @splat(81) };
    const terminal: Log.RaftReturn = .{ .cut = plan.cut, .plan_digest = auth.plan_digest };
    const bytes = try terminal.encode(2);
    for (&logs) |*log| {
        try log.retain(Log.sealDigest(&bytes), 0, &bytes);
        try log.learnFrom(3, try log.slot(plan.cut), Log.sealDigest(&bytes));
    }
    const producer = try plan.attest(a, source.log, &source, draft.snapshot, rows, voterKey(auth.verification_root, 41, 1));
    var witness: Application = .{ .log = &logs[1], .applied = plan.cut };
    const key = voterKey(auth.verification_root, 41, 2);
    const seal = try plan.attestWitness(a, witness.log, &witness, rows, key);
    // A fresh target reopens the approved plan from JSON on restart.
    const encoded = try std.json.Stringify.valueAlloc(a, plan, .{});
    defer a.free(encoded);
    var reopened = try std.json.parseFromSlice(ReturnPlan, a, encoded, .{});
    defer reopened.deinit();
    try reopened.value.verify(auth, &.{ producer, seal }, draft.snapshot, rows);
    // The committed prefix is unchanged. Neither scoped class may hide a
    // different journal result, and the ordinary rejection is still checked.
    for (1..5) |slot| {
        witness.changed = slot;
        try std.testing.expectError(error.ConflictingHandoff, plan.attestWitness(a, witness.log, &witness, rows, key));
    }
    var stripped = plan;
    stripped.scoped_outcomes_sha256 = null;
    try std.testing.expectError(error.ConflictingHandoff, stripped.verify(auth, &.{ producer, seal }, draft.snapshot, rows));
}
