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
    }

    pub fn digest(self: Plan) ![32]u8 {
        try self.validate();
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("Antfly Raft to QuePaxa cold handoff v1");
        var id: [16]u8 = undefined;
        std.mem.writeInt(u128, &id, self.migration, .little);
        hash.update(&id);
        var field: [8]u8 = undefined;
        for ([_]u64{ self.group, self.term, self.index, self.application }) |number| {
            std.mem.writeInt(u64, &field, number, .little);
            hash.update(&field);
        }
        hash.update(&self.snapshot_sha256);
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
        return Receipt.sign(node, hash, signing_key);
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
            const expected = Receipt.sign(record.node, hash, voterKey(verification_root, self.group, record.node));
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
        var mac = Mac.init(&key);
        mac.update("Antfly durable Raft source seal v1");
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
