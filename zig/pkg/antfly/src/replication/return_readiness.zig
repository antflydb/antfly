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

//! Evidence that a destination reopened the exact durable native return cut.
const std = @import("std");
const handoff = @import("handoff.zig");
const signing = @import("antfly_local_sources").storage_db_root_signing_identity;

const detached = @import("../metadata/detached_proof.zig");
const family = detached.Family.raft_return_readiness;

pub const Scope = struct {
    metadata_group: u64,
    metadata_incarnation: [32]u8,
    table_id: u64,
    target_group: u64,
    plan_digest: [32]u8,
};

pub const Destination = struct {
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
    public_key: [32]u8,
    // The verifier is supplied from catalog enrollment, never the wire.
    pq_key_id: ?[32]u8 = null,
};

pub const Receipt = struct {
    scope: Scope,
    node_id: u64,
    store_id: u64,
    root_incarnation: u128,
    proof: detached.ConsensusProof,

    /// The issuer holds the exclusive WAL owner after verifying the checkpoint.
    pub fn sign(scope: Scope, destination: Destination, root: signing.State, pq: *const signing.PqIdentity) !Receipt {
        if (root.root_incarnation != destination.root_incarnation or pq.root_incarnation != destination.root_incarnation or
            !std.mem.eql(u8, &root.public_key, &destination.public_key))
            return error.WrongReplicaRoot;
        var receipt: Receipt = .{
            .scope = scope,
            .node_id = destination.node_id,
            .store_id = destination.store_id,
            .root_incarnation = destination.root_incarnation,
            .proof = undefined,
        };
        receipt.proof = try detached.ConsensusProof.sign(family, root, pq, try receipt.message());
        return receipt;
    }

    pub fn verify(self: *const Receipt, scope: Scope, destination: Destination) !void {
        if (!std.meta.eql(self.scope, scope) or self.node_id != destination.node_id or
            self.store_id != destination.store_id or self.root_incarnation != destination.root_incarnation)
            return error.ConflictingReturnReadiness;
        const pin = destination.pq_key_id orelse return error.InvalidReturnReadinessSignature;
        const actual = self.proof.keyId() catch return error.InvalidReturnReadinessSignature;
        if (!std.mem.eql(u8, &pin, &actual)) return error.InvalidReturnReadinessSignature;
        self.proof.verify(family, destination.public_key, try self.message()) catch
            return error.InvalidReturnReadinessSignature;
    }

    fn message(self: *const Receipt) ![32]u8 {
        if (self.scope.metadata_group == 0 or self.scope.table_id == 0 or self.scope.target_group == 0 or
            self.node_id == 0 or self.store_id == 0 or self.root_incarnation == 0 or
            std.mem.allEqual(u8, &self.scope.metadata_incarnation, 0) or
            std.mem.allEqual(u8, &self.scope.plan_digest, 0))
            return error.ConflictingReturnReadiness;

        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update(family.domain());
        hash.update(&self.scope.metadata_incarnation);
        hash.update(&self.scope.plan_digest);
        for ([_]u64{ self.scope.metadata_group, self.scope.table_id, self.scope.target_group, self.node_id, self.store_id }) |id| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, id, .big);
            hash.update(&encoded);
        }
        var encoded_root: [16]u8 = undefined;
        std.mem.writeInt(u128, &encoded_root, self.root_incarnation, .big);
        hash.update(&encoded_root);
        return hash.finalResult();
    }
};

/// A protected reservation has no receipts yet. Use the same ordered,
/// distinct physical roster at preflight and at final publication.
pub fn verifyDestinations(plan: handoff.ReturnPlan, enrolled: []const Destination) !void {
    if (enrolled.len != plan.target_voters.len) return error.IncompleteReturnReadiness;
    for (enrolled, plan.target_voters, 0..) |destination, node_id, index| {
        if (destination.node_id != node_id) return error.ConflictingReturnReadiness;
        const pin = destination.pq_key_id orelse return error.InvalidReturnReadinessSignature;
        for (enrolled[0..index]) |prior| {
            if (destination.store_id == prior.store_id or destination.root_incarnation == prior.root_incarnation or
                std.mem.eql(u8, &pin, &prior.pq_key_id.?) or
                std.mem.eql(u8, &destination.public_key, &prior.public_key))
                return error.ConflictingReturnReadiness;
        }
    }
}

/// Verify that every intended voter has a receipt from a distinct enrolled
/// physical root. The caller supplies the enrolled identities at its catalog cut.
pub fn verifyAll(plan: handoff.ReturnPlan, scope: Scope, enrolled: []const Destination, ready: []const Receipt) !void {
    if (scope.target_group != plan.target_group or
        !std.mem.eql(u8, &scope.plan_digest, &try plan.digest()))
        return error.ConflictingReturnReadiness;
    if (ready.len != plan.target_voters.len)
        return error.IncompleteReturnReadiness;
    try verifyDestinations(plan, enrolled);
    var seen: [255]bool = @splat(false);
    for (ready) |*receipt| {
        const index = std.mem.indexOfScalar(u64, plan.target_voters, receipt.node_id) orelse
            return error.ConflictingReturnReadiness;
        if (seen[index]) return error.ConflictingReturnReadiness;
        try receipt.verify(scope, enrolled[index]);
        seen[index] = true;
    }
}
